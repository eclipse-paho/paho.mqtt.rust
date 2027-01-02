// paho-mqtt/src/runtime/tls_config.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.

/*******************************************************************************
 * Copyright (c) 2026 Frank Pagliughi <fpagliughi@mindspring.com>
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    http://www.eclipse.org/legal/epl-v20.html
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 *    Frank Pagliughi - initial implementation and documentation
 *******************************************************************************/
//! Translation of [`TlsOptions`](crate::TlsOptions) into TLS library
//! configuration.
//!
//! Nothing here touches an async runtime: the same `make_tls_config` serves
//! both the tokio (`tls`) and smol (`smol-tls`) rustls transports, and
//! `make_openssl_config` serves the tokio OpenSSL transport. The `*_rt`
//! modules wrap the resulting configuration in their runtime's connector.
//!
//! The rustls items are compiled for `tls` or `smol-tls`; the OpenSSL item
//! for `openssl` without `tls` (the tokio backend prefers rustls when both
//! are enabled, matching `tokio_rt`).

#[cfg(all(feature = "openssl", not(feature = "tls")))]
use openssl::{
    pkey::{PKey, Private},
    ssl::{SslConnector, SslMethod, SslRef, SslVerifyMode, SslVersion as OpenSslProtoVersion},
    x509::{X509, store::X509StoreBuilder, verify::X509VerifyFlags},
};
#[cfg(any(feature = "tls", feature = "smol-tls"))]
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
#[cfg(all(feature = "openssl", not(feature = "tls")))]
use std::path::Path;
#[cfg(any(feature = "tls", feature = "smol-tls"))]
use std::sync::Arc as StdArc;

use crate::{Error, Result, TlsError, TlsErrorKind};

#[cfg(any(feature = "tls", feature = "smol-tls"))]
type TlsResult<T> = std::result::Result<T, rustls::Error>;

/// An error for `TlsOptions` that cannot be turned into a configuration.
pub(crate) fn config_err(msg: impl ToString) -> Error {
    TlsError::new(TlsErrorKind::Config, msg.to_string()).into()
}

// The errors for certificate and key files, worded the same for both
// backends.

/// A certificate or key file that holds something the backend can't parse.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
fn bad_file_err(path: &std::path::Path, err: impl std::fmt::Display) -> Error {
    config_err(format!("{}: {err}", path.display()))
}

/// A certificate file that holds no PEM certificate.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
fn no_certificate_err(path: &std::path::Path) -> Error {
    config_err(format!("no certificate found in {}", path.display()))
}

/// Held while a client's TLS configuration is being built, so that a
/// client has only one build under way at a time. One per client, shared by
/// all its connects.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub(crate) type BuildLock = std::sync::Arc<futures::lock::Mutex<()>>;

/// Builds a TLS configuration from `tls` on a thread of its own, and awaits
/// the result.
///
/// Building one reads files and parses the system's CA certificates, which
/// takes some tens of milliseconds, or as long as a file on a hung network
/// mount takes to read. On the event loop that would stall every client on
/// the runtime, and `connect_timeout` couldn't fire meanwhile. It is built
/// again for each attempt, rather than once, so that a client that
/// reconnects for months picks up renewed certificates.
///
/// The thread is detached rather than taken from the runtime's blocking
/// pool: a runtime waits for its blocking tasks when it shuts down, so a
/// read that never returns would also hang dropping the last client. Left
/// alone, the thread ends whenever the read does. A panic in `build` fails
/// this connect attempt instead of ending the event loop.
///
/// The thread holds the client's `lock` until it ends. An attempt that
/// times out leaves its thread behind, and each later one would start
/// another, leaking a thread per attempt for as long as the read stays
/// stuck. Instead, a later attempt waits for the lock, and ends at its
/// `connect_timeout` without starting a thread. Once the stuck read ends,
/// the next attempt builds afresh, reading the files again.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub(crate) async fn build_off_loop<T: Send + 'static>(
    tls: &crate::TlsOptions,
    lock: &BuildLock,
    build: fn(&crate::TlsOptions) -> Result<T>,
) -> Result<T> {
    let guard = lock.clone().lock_owned().await;
    let tls = tls.clone();
    let (tx, rx) = futures::channel::oneshot::channel();
    std::thread::Builder::new()
        .name("paho-tls-config".into())
        .spawn(move || {
            let _guard = guard;
            let _ = tx.send(build(&tls));
        })
        .map_err(Error::Io)?;
    rx.await
        .map_err(|_| config_err("building the TLS configuration panicked"))?
}

/// The TLS error an I/O error carries, as an [`Error::Tls`], if it carries
/// one; `None` for a plain I/O error, and always without a TLS feature.
///
/// In TLS 1.3 the client finishes its handshake before the server has
/// judged the client's certificate (RFC 8446 §2), so a refusal arrives as an
/// alert on the first read after it. The TLS streams report that read as an
/// I/O error wrapping the TLS library's own error, which is how it is
/// recognised here.
pub(crate) fn tls_cause(err: &std::io::Error) -> Option<Error> {
    let inner = err.get_ref()?;
    let is_tls = false;
    #[cfg(any(feature = "tls", feature = "smol-tls"))]
    let is_tls = is_tls || inner.is::<rustls::Error>();
    #[cfg(all(feature = "openssl", not(feature = "tls")))]
    let is_tls = is_tls || inner.is::<openssl::ssl::Error>();
    #[cfg(not(any(feature = "tls", feature = "smol-tls", feature = "openssl")))]
    let _ = inner;
    is_tls.then(|| TlsError::new(TlsErrorKind::HandshakeFailed, err.to_string()).into())
}

/// `err` as an [`Error::Tls`] if it is an [`Error::Io`] carrying a TLS
/// error (see [`tls_cause`]), and unchanged otherwise.
pub(crate) fn classify_io(err: Error) -> Error {
    match err {
        Error::Io(io) => tls_cause(&io).unwrap_or(Error::Io(io)),
        err => err,
    }
}

/// An error for a host that rustls will not take as a server name.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
pub(crate) fn invalid_server_name(host: &str) -> Error {
    TlsError::new(
        TlsErrorKind::InvalidServerName,
        format!("invalid TLS server name: {host}"),
    )
    .into()
}

/// Classifies a failed rustls handshake.
///
/// The async connectors report it as an I/O error wrapping the
/// [`rustls::Error`]. One that wraps nothing failed in the transport, part
/// way through the handshake.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
pub(crate) fn rustls_handshake_err(err: std::io::Error) -> Error {
    use rustls::CertificateError::*;

    let cause = err.get_ref().and_then(|e| e.downcast_ref());
    let kind = match cause {
        Some(rustls::Error::InvalidCertificate(cert_err)) => match cert_err {
            UnknownIssuer => TlsErrorKind::UntrustedCertificate,
            // rustls shows an `Other` error by its `Debug`, which would
            // leave out what to do about it.
            Other(e) if e.0.is::<CaAsServerCert>() => {
                let msg = format!("invalid peer certificate: {}", e.0);
                return TlsError::new(TlsErrorKind::UntrustedCertificate, msg).into();
            }
            NotValidForName | NotValidForNameContext { .. } => TlsErrorKind::HostnameMismatch,
            Expired | ExpiredContext { .. } => TlsErrorKind::CertificateExpired,
            NotValidYet | NotValidYetContext { .. } => TlsErrorKind::CertificateNotYetValid,
            _ => TlsErrorKind::HandshakeFailed,
        },
        _ => TlsErrorKind::HandshakeFailed,
    };
    TlsError::new(kind, err.to_string()).into()
}

/// Classifies a failed OpenSSL handshake on `ssl`.
///
/// The handshake error only says that verification failed; the reason is in
/// the verify result. These are the `X509_V_ERR_*` values, which the
/// `openssl` crate does not name.
///
/// OpenSSL records a verify result even when it is not verifying, so the
/// result counts only when the peer was being verified. Otherwise a server
/// that refused us for some other reason, such as having no client
/// certificate, would be reported as untrusted. When verifying, any result
/// other than `X509_V_OK` is added to the message, so that a reason with no
/// kind of its own (a revoked certificate, or one for the wrong purpose)
/// still says what it was.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
pub(crate) fn openssl_handshake_err(ssl: &SslRef, err: openssl::ssl::Error) -> Error {
    use openssl::x509::X509VerifyResult;

    let result = ssl
        .verify_mode()
        .contains(SslVerifyMode::PEER)
        .then(|| ssl.verify_result())
        .filter(|&r| r != X509VerifyResult::OK);
    let kind = match result.map(|r| r.as_raw()) {
        // UNABLE_TO_GET_ISSUER_CERT, DEPTH_ZERO_SELF_SIGNED_CERT,
        // SELF_SIGNED_CERT_IN_CHAIN, UNABLE_TO_GET_ISSUER_CERT_LOCALLY,
        // UNABLE_TO_VERIFY_LEAF_SIGNATURE, CERT_UNTRUSTED
        Some(2 | 18 | 19 | 20 | 21 | 27) => TlsErrorKind::UntrustedCertificate,
        // HOSTNAME_MISMATCH, IP_ADDRESS_MISMATCH
        Some(62 | 64) => TlsErrorKind::HostnameMismatch,
        // CERT_HAS_EXPIRED
        Some(10) => TlsErrorKind::CertificateExpired,
        // CERT_NOT_YET_VALID
        Some(9) => TlsErrorKind::CertificateNotYetValid,
        _ => TlsErrorKind::HandshakeFailed,
    };
    let message = match result {
        Some(r) => format!("{err}: {}", r.error_string()),
        None => err.to_string(),
    };
    TlsError::new(kind, message).into()
}

/// A [`rustls::client::danger::ServerCertVerifier`] that accepts any certificate.
///
/// Used when `TlsOptions::enable_server_cert_auth` is `false`.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
#[derive(Debug)]
struct NoCertVerifier;

#[cfg(any(feature = "tls", feature = "smol-tls"))]
impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> TlsResult<rustls::client::danger::ServerCertVerified> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> TlsResult<rustls::client::danger::HandshakeSignatureValid> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> TlsResult<rustls::client::danger::HandshakeSignatureValid> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        use rustls::SignatureScheme::*;
        vec![
            RSA_PKCS1_SHA1,
            ECDSA_SHA1_Legacy,
            RSA_PKCS1_SHA256,
            ECDSA_NISTP256_SHA256,
            RSA_PKCS1_SHA384,
            ECDSA_NISTP384_SHA384,
            RSA_PKCS1_SHA512,
            ECDSA_NISTP521_SHA512,
            RSA_PSS_SHA256,
            RSA_PSS_SHA384,
            RSA_PSS_SHA512,
            ED25519,
            ED448,
        ]
    }
}

/// The verifier for a connect that checks the server's certificate:
/// webpki's, with two exceptions.
///
/// * With `TlsOptions::verify` off, a certificate that doesn't name the
///   host is accepted. The certificate must still be issued by a trusted
///   CA, be in date, and be valid for its purpose. That is the case for a
///   broker reached by an address its certificate does not name: an IP
///   address, a tunnel, a test rig whose certificate says `localhost`. It
///   is a real weakening, since any host holding *any* certificate from a
///   trusted CA is accepted, and should be a deliberate choice.
///
/// * A server certificate marked as a CA (`CA:TRUE`), which webpki refuses
///   (RFC 5280 §4.2.1.9 keeps CA certificates for signing others), is
///   accepted if it is, byte for byte, one of those the user named in
///   `trust_store` or `ca_path`: the usual self-signed certificate of a
///   small or test installation, which `openssl req -x509` marks as a CA by
///   default. The name is still checked, unless `verify` is off, and the
///   handshake's signature still proves the server holds the key. The dates
///   are checked by webpki before the CA flag, so an expired certificate is
///   refused as expired and never gets this far. The system's CA
///   certificates are not held for this.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
#[derive(Debug)]
struct TrustStoreVerifier {
    inner: StdArc<rustls::client::WebPkiServerVerifier>,
    /// The certificates from `trust_store` and `ca_path`.
    named: Vec<CertificateDer<'static>>,
    /// Whether the certificate must name the host (`TlsOptions::verify`).
    verify_name: bool,
}

/// Why a server certificate marked as a CA was refused, with what to do
/// about it.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
#[derive(Debug)]
struct CaAsServerCert;

#[cfg(any(feature = "tls", feature = "smol-tls"))]
impl std::fmt::Display for CaAsServerCert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the server's certificate is a CA certificate (CA:TRUE); to trust it, \
             add it to the trust store, or reissue it with CA:FALSE",
        )
    }
}

#[cfg(any(feature = "tls", feature = "smol-tls"))]
impl std::error::Error for CaAsServerCert {}

#[cfg(any(feature = "tls", feature = "smol-tls"))]
impl rustls::client::danger::ServerCertVerifier for TrustStoreVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> TlsResult<rustls::client::danger::ServerCertVerified> {
        use rustls::CertificateError::{NotValidForName, NotValidForNameContext, Other};
        use rustls::Error::InvalidCertificate;
        use rustls::client::danger::ServerCertVerified;

        let res = self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        );
        match res {
            Err(InvalidCertificate(NotValidForName | NotValidForNameContext { .. }))
                if !self.verify_name =>
            {
                Ok(ServerCertVerified::assertion())
            }
            // webpki reports a CA used as a server certificate only by its
            // name, which its `Display` gives. Should that change, such a
            // certificate is refused, as webpki refused it.
            Err(InvalidCertificate(Other(e))) if e.to_string() == "CaUsedAsEndEntity" => {
                if !self.named.iter().any(|c| c.as_ref() == end_entity.as_ref()) {
                    let why = rustls::OtherError(StdArc::new(CaAsServerCert));
                    return Err(InvalidCertificate(Other(why)));
                }
                // Parsing refuses an X.509 v1 certificate, as webpki does.
                let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
                if self.verify_name {
                    rustls::client::verify_server_name(&cert, server_name)?;
                }
                Ok(ServerCertVerified::assertion())
            }
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> TlsResult<rustls::client::danger::HandshakeSignatureValid> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> TlsResult<rustls::client::danger::HandshakeSignatureValid> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// The rustls crypto provider this build was made with, chosen by feature:
/// aws-lc-rs's FIPS module under `fips`, otherwise `ring` if that is on, and
/// otherwise aws-lc-rs, the default.
///
/// `ring` wins over `aws-lc` because it is only ever asked for explicitly,
/// while `aws-lc` may be on only as a default. `fips` and `ring` together,
/// and a rustls feature with neither provider, are compile errors in
/// `lib.rs`.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn crypto_provider() -> rustls::crypto::CryptoProvider {
    #[cfg(feature = "fips")]
    return rustls::crypto::default_fips_provider();

    // rustls deprecated this constructor because ring has no post-quantum
    // key exchange, not because it is going away; it names no replacement,
    // and silences the warning for its own calls. aws-lc-rs, the default,
    // has the hybrid X25519MLKEM768. `ring` remains for those who ask for
    // it, chiefly to cross-build without aws-lc-rs.
    #[cfg(all(feature = "ring", not(feature = "fips")))]
    #[allow(deprecated)]
    return rustls::crypto::ring::default_provider();

    #[cfg(all(feature = "aws-lc", not(any(feature = "ring", feature = "fips"))))]
    return rustls::crypto::aws_lc_rs::default_provider();

    // No provider: `lib.rs` has already refused the build, and this keeps
    // that the only error reported.
    #[cfg(not(any(feature = "aws-lc", feature = "ring")))]
    unreachable!()
}

/// Filters a provider's cipher suites to those named in `spec`, keeping
/// the provider's order of preference.
///
/// `spec` is a list of suite names separated by `:`, `,`, or spaces, in any
/// case: rustls's names, such as `TLS13_AES_256_GCM_SHA384` and
/// `TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`, and for TLS 1.3 also the names
/// in RFC 8446 §B.4, such as `TLS_AES_256_GCM_SHA384`, which OpenSSL takes,
/// so that one list of TLS 1.3 suites works with both backends. A name that
/// matches none of `suites`, the ones the build's provider offers, is
/// logged as a warning and passed over. Returns an error if no name matches.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn filter_cipher_suites(
    suites: &[rustls::SupportedCipherSuite],
    spec: &str,
) -> Result<Vec<rustls::SupportedCipherSuite>> {
    let name_of = |cs: &rustls::SupportedCipherSuite| format!("{:?}", cs.suite());

    let mut requested = std::collections::HashSet::new();
    for name in spec.split([':', ',', ' ', '\t']).filter(|s| !s.is_empty()) {
        let upper = name.to_ascii_uppercase();
        // The RFC 8446 names of the TLS 1.3 suites. No TLS 1.2 suite in
        // rustls is named this way: theirs all name a key exchange first.
        let rustls_name = match upper.strip_prefix("TLS_") {
            Some(rest) if rest.starts_with("AES_") || rest.starts_with("CHACHA20_") => {
                format!("TLS13_{rest}")
            }
            _ => upper,
        };
        if suites.iter().any(|cs| name_of(cs) == rustls_name) {
            requested.insert(rustls_name);
        } else {
            log::warn!(
                "enabled_cipher_suites: passing over {name:?}, \
                 which the rustls crypto provider in this build doesn't offer"
            );
        }
    }

    let filtered: Vec<rustls::SupportedCipherSuite> = suites
        .iter()
        .filter(|cs| requested.contains(&name_of(cs)))
        .copied()
        .collect();

    if filtered.is_empty() {
        return Err(config_err(format!(
            "no recognized cipher suites in '{spec}'; use names such as \
             TLS_AES_256_GCM_SHA384 or TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"
        )));
    }
    Ok(filtered)
}

/// Builds a [`rustls::ClientConfig`] from [`TlsOptions`](crate::TlsOptions).
///
/// Implements all `TlsOptions` fields that are applicable to the rustls
/// backend:
///
/// * `trust_store` — PEM file of trusted CA certificates.
/// * `ca_path` — directory of PEM CA certificate files (all files loaded).
/// * `key_store` / `private_key` — client certificate and private key.
/// * `private_key_password` — with the `encrypted-keys` feature, decrypts an
///   encrypted PKCS#8 key (`ENCRYPTED PRIVATE KEY`, PBES2); see
///   [`read_pem_private_key`].
/// * `enable_server_cert_auth` — when `false`, installs [`NoCertVerifier`].
/// * `version` — the lowest allowed TLS protocol version; TLS 1.0 and 1.1
///   are not supported by rustls and fall back to TLS 1.2 with a warning.
/// * `enabled_cipher_suites` — colon/comma list of rustls suite names;
///   empty string keeps all defaults.
/// * `protos` — ALPN protocol list.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
pub(crate) fn make_tls_config(tls: &crate::TlsOptions) -> Result<StdArc<rustls::ClientConfig>> {
    use crate::TlsVersion;
    use rustls::RootCertStore;

    // ---- Root certificate store ----
    let mut root_store = RootCertStore::empty();

    // The system's CA certificates, which only a verifying connect needs.
    // What can't be loaded is logged and passed over: it would otherwise
    // fail connects that never use it, such as one with its own trust
    // store. A verifying connect left with no CA at all fails below,
    // giving these errors.
    let mut native_errors = Vec::new();
    if tls.enable_server_cert_auth && !tls.disable_default_trust_store {
        let native = rustls_native_certs::load_native_certs();
        for e in &native.errors {
            log::warn!("system CA certificates: {e}");
        }
        root_store.add_parsable_certificates(native.certs);
        native_errors = native.errors;
    }

    // The certificates the user named, in `trust_store` and `ca_path`.
    let mut named = Vec::new();

    if let Some(trust_store) = &tls.trust_store {
        for cert in read_pem_certs(trust_store)? {
            root_store
                .add(cert.clone())
                .map_err(|e| bad_file_err(trust_store, e))?;
            named.push(cert);
        }
    }

    // ca_path: load every certificate in each file of the directory; pass
    // over unreadable and non-PEM files so that mixed-content directories
    // work, logging each, and damaged entries, keeping the rest of the file.
    if let Some(ca_path) = &tls.ca_path {
        for entry in std::fs::read_dir(ca_path).map_err(Error::Io)? {
            let path = entry.map_err(Error::Io)?.path();
            if !path.is_file() {
                continue;
            }
            let pem = match std::fs::read(&path) {
                Ok(pem) => pem,
                Err(e) => {
                    log::debug!("ca_path: passing over {}: {e}", path.display());
                    continue;
                }
            };
            let mut found = false;
            for cert in CertificateDer::pem_slice_iter(&pem) {
                match cert.map_err(|e| e.to_string()).and_then(|cert| {
                    root_store.add(cert.clone()).map_err(|e| e.to_string())?;
                    Ok(cert)
                }) {
                    Ok(cert) => {
                        named.push(cert);
                        found = true;
                    }
                    Err(e) => {
                        log::debug!("ca_path: passing over an entry in {}: {e}", path.display())
                    }
                }
            }
            if !found {
                log::debug!("ca_path: passing over {}: no certificate", path.display());
            }
        }
    }

    if tls.enable_server_cert_auth && root_store.is_empty() {
        let why = if tls.disable_default_trust_store {
            "the system's are turned off (disable_default_trust_store)".to_string()
        } else if native_errors.is_empty() {
            "the system has none".to_string()
        } else {
            let errors: Vec<_> = native_errors.iter().map(|e| e.to_string()).collect();
            format!("the system's could not be loaded: {}", errors.join("; "))
        };
        return Err(config_err(format!("no trusted CA certificates: {why}")));
    }

    // ---- Crypto provider (cipher suites) ----
    let mut provider = crypto_provider();
    if !tls.enabled_cipher_suites.is_empty() {
        provider.cipher_suites =
            filter_cipher_suites(&provider.cipher_suites, &tls.enabled_cipher_suites)?;
    }

    // ---- Protocol versions ----
    let versions: &[&'static rustls::SupportedProtocolVersion] = match tls.version {
        TlsVersion::Default | TlsVersion::Tls1_2 => {
            &[&rustls::version::TLS12, &rustls::version::TLS13]
        }
        TlsVersion::Tls1_0 | TlsVersion::Tls1_1 => {
            log::warn!(
                "TLS 1.0/1.1 are not supported by the rustls backend; \
                 using TLS 1.2 as the minimum version"
            );
            &[&rustls::version::TLS12, &rustls::version::TLS13]
        }
        TlsVersion::Tls1_3 => &[&rustls::version::TLS13],
    };

    // ---- Config builder ----
    let provider_arc = StdArc::new(provider);
    let builder = rustls::ClientConfig::builder_with_provider(provider_arc.clone())
        .with_protocol_versions(versions)
        .map_err(config_err)?;

    // ---- Certificate verification ----
    //
    // Two independent switches, as in the Paho C library:
    //   enable_server_cert_auth — check the chain at all
    //   verify                  — check that the name matches the host
    // Turning the first off makes the second irrelevant.
    let wants_client = match (tls.enable_server_cert_auth, tls.verify) {
        (false, _) => builder
            .dangerous()
            .with_custom_certificate_verifier(StdArc::new(NoCertVerifier)),
        (true, verify_name) => {
            let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(
                StdArc::new(root_store),
                provider_arc.clone(),
            )
            .build()
            .map_err(config_err)?;
            let verifier = TrustStoreVerifier {
                inner,
                named,
                verify_name,
            };
            builder
                .dangerous()
                .with_custom_certificate_verifier(StdArc::new(verifier))
        }
    };

    // ---- Client authentication ----
    let mut config = if let Some(key_store) = &tls.key_store {
        let certs = read_pem_certs(key_store)?;
        let key_path = tls.private_key.as_ref().unwrap_or(key_store);
        let password = tls.private_key_password.as_deref().unwrap_or("");
        let key = read_pem_private_key(key_path, password)?;

        wants_client
            .with_client_auth_cert(certs, key)
            .map_err(config_err)?
    } else {
        wants_client.with_no_client_auth()
    };

    // ---- ALPN protocols ----
    if !tls.protos.is_empty() {
        config.alpn_protocols = tls.protos.iter().map(|p| p.as_bytes().to_vec()).collect();
    }

    Ok(StdArc::new(config))
}

/// Reads every certificate in a PEM file, for rustls.
///
/// A file that can't be read is an `Error::Io`. One that holds no
/// certificate, a DER file among them, or a damaged entry, is a
/// configuration error naming the file. The file is read whole before it
/// is parsed, so a read that fails is one error, however the parser would
/// have taken it.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn read_pem_certs(path: &std::path::Path) -> Result<Vec<CertificateDer<'static>>> {
    let pem = std::fs::read(path).map_err(Error::Io)?;
    let certs = CertificateDer::pem_slice_iter(&pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| bad_file_err(path, e))?;
    if certs.is_empty() {
        return Err(no_certificate_err(path));
    }
    Ok(certs)
}

/// How to turn a key that rustls cannot read into one that it can.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
const CONVERT_KEY: &str = "convert it with `openssl pkcs8 -topk8 -v2 aes-256-cbc`";

/// Reads the first private key in a PEM file, for rustls: PKCS#8, PKCS#1
/// (RSA), or SEC1 (EC).
///
/// rustls takes only plaintext keys. With the `encrypted-keys` feature, an
/// encrypted PKCS#8 key (`-----BEGIN ENCRYPTED PRIVATE KEY-----`, PBES2 with
/// PBKDF2 (HMAC-SHA-1 or SHA-2) or scrypt and AES-CBC or 3DES-CBC: what
/// `openssl pkcs8 -topk8 -v2 aes-256-cbc` writes, and the default of
/// OpenSSL 3) is decrypted here with `password`; see
/// [`decrypt_private_key`]. Without the feature it is refused, with an error
/// that names the feature. A key that is not encrypted is used as it is,
/// whether or not a password is set, as OpenSSL does.
///
/// A file that can't be read is an `Error::Io`. An encrypted key without a
/// password, or one the password does not decrypt, is `Config`; an encrypted
/// key without the `encrypted-keys` feature, the older PEM encryption
/// (`Proc-Type: 4,ENCRYPTED` headers) and the PBES1 / PKCS#12 schemes are
/// `Unsupported`. An encrypted key is recognised by its
/// PEM markers before parsing, since the parser takes an encrypted PKCS#8
/// key for no key at all, and the older PEM encryption for damaged base64.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn read_pem_private_key(path: &std::path::Path, password: &str) -> Result<PrivateKeyDer<'static>> {
    let pem = std::fs::read(path).map_err(Error::Io)?;

    let find = |marker: &[u8]| pem.windows(marker.len()).position(|w| w == marker);
    if let Some(start) = find(b"-----BEGIN ENCRYPTED PRIVATE KEY-----") {
        return decrypt_private_key(path, &pem[start..], password);
    }
    if find(b"Proc-Type: 4,ENCRYPTED").is_some() {
        let why = format!(
            "the private key is encrypted in the legacy OpenSSL format \
             (Proc-Type: 4,ENCRYPTED), which rustls can't read; {CONVERT_KEY}, \
             or build with the `openssl` feature"
        );
        return Err(unsupported_key_err(path, why));
    }

    PrivateKeyDer::from_pem_slice(&pem).map_err(|e| match e {
        rustls::pki_types::pem::Error::NoItemsFound => bad_file_err(path, "no private key found"),
        e => bad_file_err(path, e),
    })
}

/// A private key in a form that rustls, or this build, can't read.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn unsupported_key_err(path: &std::path::Path, why: impl std::fmt::Display) -> Error {
    TlsError::new(
        TlsErrorKind::Unsupported,
        format!("{}: {why}", path.display()),
    )
    .into()
}

/// Refuses an encrypted PKCS#8 key: decrypting it takes the `encrypted-keys`
/// feature, which this build does not have.
#[cfg(all(
    any(feature = "tls", feature = "smol-tls"),
    not(feature = "encrypted-keys")
))]
fn decrypt_private_key(
    path: &std::path::Path,
    _pem: &[u8],
    _password: &str,
) -> Result<PrivateKeyDer<'static>> {
    Err(unsupported_key_err(
        path,
        "the private key is encrypted, which rustls can't read: enable the \
         `encrypted-keys` feature of paho-mqtt to decrypt it with the private \
         key password, or decrypt it beforehand with \
         `openssl pkcs8 -in encrypted.pem -out plain.pem`",
    ))
}

/// Decrypts an encrypted PKCS#8 key with `password`. `pem` starts at the
/// key's `-----BEGIN ENCRYPTED PRIVATE KEY-----` line, and `path` is the
/// file it came from, for the errors.
///
/// The decrypted key is not protected in memory. The buffer it is decrypted
/// into is handed to rustls as it is, with no copy made here, but rustls and
/// its crypto provider make copies of their own and wipe none of them when
/// they are freed, so the plaintext key can outlive the connection in freed
/// memory, and is in the process's memory (and in a core dump of it) for as
/// long as the client configuration lives. That is the same exposure as a
/// key file that was never encrypted: the encryption protects the key at
/// rest, not in the running process.
#[cfg(all(any(feature = "tls", feature = "smol-tls"), feature = "encrypted-keys"))]
fn decrypt_private_key(
    path: &std::path::Path,
    pem: &[u8],
    password: &str,
) -> Result<PrivateKeyDer<'static>> {
    const END: &[u8] = b"-----END ENCRYPTED PRIVATE KEY-----";

    if password.is_empty() {
        return Err(bad_file_err(
            path,
            "the private key is encrypted and no private_key_password is set",
        ));
    }
    let end = pem
        .windows(END.len())
        .position(|w| w == END)
        .map(|i| i + END.len())
        .ok_or_else(|| bad_file_err(path, "the encrypted private key has no END line"))?;
    let (_, der) = pkcs8::der::pem::decode_vec(&pem[..end]).map_err(|e| {
        bad_file_err(
            path,
            format!("the encrypted private key is not valid PEM: {e}"),
        )
    })?;
    // A scheme pkcs5 does not know at all (such as the PKCS#12 PBEs of
    // `openssl pkcs8 -topk8` in OpenSSL 1.x) fails already here.
    let info = pkcs8::EncryptedPrivateKeyInfoRef::try_from(der.as_slice()).map_err(|e| {
        let why = format!(
            "the encrypted private key is not PKCS#8 with a supported \
             encryption scheme ({e}); {CONVERT_KEY}"
        );
        unsupported_key_err(path, why)
    })?;
    let wrong_password = || {
        bad_file_err(
            path,
            "the private key could not be decrypted: wrong private key password?",
        )
    };
    // Decrypted with the scheme itself rather than `info.decrypt()`: that
    // returns a `SecretDocument`, which gives its bytes out only by copy,
    // while rustls wants to own them.
    let key = info
        .encryption_algorithm
        .decrypt(password, info.encrypted_data.as_ref())
        .map_err(|e| match e {
            pkcs8::pkcs5::Error::UnsupportedAlgorithm { .. }
            | pkcs8::pkcs5::Error::NoPbes1CryptSupport => {
                let why = format!(
                    "the private key's encryption scheme is not supported \
                     (PBES2 with AES-CBC or 3DES-CBC is); {CONVERT_KEY}"
                );
                unsupported_key_err(path, why)
            }
            _ => wrong_password(),
        })?;
    // A wrong password usually fails above, on the padding; when the padding
    // happens to come out right, what was decrypted is not a key.
    if pkcs8::PrivateKeyInfoRef::try_from(key.as_slice()).is_err() {
        return Err(wrong_password());
    }
    Ok(PrivateKeyDer::Pkcs8(key.into()))
}

/// Builds an OpenSSL [`SslConnector`] from [`TlsOptions`](crate::TlsOptions).
///
/// Maps all applicable `TlsOptions` fields to the OpenSSL API:
///
/// * `trust_store` — CA certificate file (PEM).
/// * `ca_path` — directory of CA certificate files.
/// * `key_store` — client certificate (PEM), followed by any intermediates,
///   which are sent with it; may also hold the private key.
/// * `private_key` — private key (PEM), if not in the key store.
/// * `private_key_password` — password for an encrypted private key; one
///   with none set is refused rather than prompted for.
/// * `enable_server_cert_auth` — when `false`, disables peer verification.
/// * `version` — minimum TLS protocol version.
/// * `enabled_cipher_suites` — TLS 1.3 suite names and an OpenSSL cipher
///   list, in one string; see [`split_cipher_suites`].
/// * `protos` — ALPN protocol list.
/// * `disable_default_trust_store` — when `true`, skips loading system CA.
///
/// The files are read here and the parsed objects handed to OpenSSL, so a
/// file that can't be read is an `Error::Io`, as with rustls.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
pub(crate) fn make_openssl_config(tls: &crate::TlsOptions) -> Result<openssl::ssl::SslConnector> {
    let mut builder = SslConnector::builder(SslMethod::tls_client()).map_err(config_err)?;

    // Server certificate verification
    builder.set_verify(if tls.enable_server_cert_auth {
        SslVerifyMode::PEER
    } else {
        SslVerifyMode::NONE
    });

    // System CA certificates. `SslConnector::builder` has already loaded
    // OpenSSL's defaults, so turning them off means replacing the store with
    // an empty one, before the explicit trust store below is added to it.
    //
    // Those defaults are the directory OpenSSL was built with (or
    // `SSL_CERT_FILE` / `SSL_CERT_DIR`), which for a vendored, static build
    // is `/usr/local/ssl` and holds nothing on most systems. So also load
    // what `openssl-probe` finds in the usual places, as the rustls backend
    // does through `rustls-native-certs`. A certificate loaded twice is
    // harmless, and the probed paths exist, so a failure to load one is
    // ignored: the handshake reports a missing root plainly enough.
    if tls.disable_default_trust_store {
        let empty = X509StoreBuilder::new().map_err(config_err)?.build();
        builder.set_cert_store(empty);
    } else {
        // The `openssl` crate panics on a path that is not UTF-8, and these
        // can come from `SSL_CERT_FILE` / `SSL_CERT_DIR`, so such a path is
        // passed over.
        let probe = openssl_probe::probe();
        let utf8 = |p: &std::path::PathBuf| p.to_str().is_some();
        if let Some(file) = probe.cert_file.filter(utf8) {
            let _ = builder.load_verify_locations(Some(&file), None);
        }
        for dir in probe.cert_dir.iter().filter(|p| utf8(p)) {
            let _ = builder.load_verify_locations(None, Some(dir));
        }
    }

    // Explicit CA certificate file: every certificate in it, read by us so
    // that a missing file is an `Error::Io`, as it is with rustls.
    if let Some(trust_store) = &tls.trust_store {
        for cert in read_certs(trust_store)? {
            builder
                .cert_store_mut()
                .add_cert(cert)
                .map_err(config_err)?;
        }
    }

    // CA certificate directory — load every certificate in each PEM file,
    // as the rustls backend does (a bundle holds several); skip non-PEM
    // files, logging each.
    if let Some(ca_path) = &tls.ca_path {
        for entry in std::fs::read_dir(ca_path).map_err(Error::Io)? {
            let path = entry.map_err(Error::Io)?.path();
            if !path.is_file() {
                continue;
            }
            let certs = std::fs::read(&path)
                .map_err(|e| e.to_string())
                .and_then(|pem| X509::stack_from_pem(&pem).map_err(|e| e.to_string()));
            match certs {
                Ok(certs) if !certs.is_empty() => {
                    for cert in certs {
                        let _ = builder.cert_store_mut().add_cert(cert);
                    }
                }
                Ok(_) => log::debug!("ca_path: passing over {}: no certificate", path.display()),
                Err(e) => log::debug!("ca_path: passing over {}: {e}", path.display()),
            }
        }
    }

    // Minimum TLS protocol version
    let mut min_ver = match tls.version {
        crate::TlsVersion::Tls1_0 => OpenSslProtoVersion::TLS1,
        crate::TlsVersion::Tls1_1 => OpenSslProtoVersion::TLS1_1,
        crate::TlsVersion::Tls1_3 => OpenSslProtoVersion::TLS1_3,
        crate::TlsVersion::Default | crate::TlsVersion::Tls1_2 => OpenSslProtoVersion::TLS1_2,
    };

    // Cipher suites. OpenSSL takes those of TLS 1.3 and those of earlier
    // versions in two separate lists, so one string is split between them:
    // the TLS 1.3 suites by name, the rest as an OpenSSL cipher list.
    // `TlsOptions::check` refuses a NUL at connect; the `openssl` crate
    // would panic on one, so it is refused here too.
    if !tls.enabled_cipher_suites.is_empty() {
        if tls.enabled_cipher_suites.contains('\0') {
            return Err(config_err("the cipher suite list holds a NUL character"));
        }
        let (tls13, older) = split_cipher_suites(&tls.enabled_cipher_suites);
        if !tls13.is_empty() {
            builder
                .set_ciphersuites(&tls13.join(":"))
                .map_err(config_err)?;
        }
        if !older.is_empty() {
            builder
                .set_cipher_list(&older.join(":"))
                .map_err(config_err)?;
        } else if !tls13.is_empty() {
            // Only TLS 1.3 suites were named, which nothing older can use.
            min_ver = OpenSslProtoVersion::TLS1_3;
        }
        // With no TLS 1.3 suite named, TLS 1.3 keeps its default suites.
        // Turning it off instead would quietly take every caller with a
        // list such as "HIGH:!aNULL" down to TLS 1.2.
    }
    builder
        .set_min_proto_version(Some(min_ver))
        .map_err(config_err)?;

    // Any certificate in the trust store is a trust anchor, not only a
    // self-signed root, as with rustls: trusting an intermediate CA alone
    // accepts the certificates it issued.
    builder
        .verify_param_mut()
        .set_flags(X509VerifyFlags::PARTIAL_CHAIN)
        .map_err(config_err)?;

    // Client certificate and private key. Both are read by us rather than
    // by OpenSSL from a path: OpenSSL's own loader sends only the first
    // certificate of the chain, and prompts on the terminal for the
    // password of an encrypted key that has none set.
    if let Some(key_store) = &tls.key_store {
        let mut certs = read_certs(key_store)?.into_iter();
        if let Some(leaf) = certs.next() {
            builder.set_certificate(&leaf).map_err(config_err)?;
        }
        // The intermediates, which the server needs to link the leaf to a
        // root it trusts (RFC 8446 §4.4.2).
        for cert in certs {
            builder.add_extra_chain_cert(cert).map_err(config_err)?;
        }

        let key_path = tls.private_key.as_ref().unwrap_or(key_store);
        let key = read_private_key(key_path, tls.private_key_password.as_deref().unwrap_or(""))?;
        // OpenSSL refuses a key of the certificate's type that doesn't match
        // it, but files a key of another type in a slot of its own; only
        // `check_private_key` catches that one, as "no certificate assigned".
        builder
            .set_private_key(&key)
            .and_then(|_| builder.check_private_key())
            .map_err(|e| {
                config_err(format!(
                    "the private key does not match the certificate ({e})"
                ))
            })?;
    }

    // ALPN protocol negotiation (wire-format: length-prefixed byte strings)
    if !tls.protos.is_empty() {
        let mut wire = Vec::new();
        for proto in &tls.protos {
            // One length byte each (RFC 7301 §3.1). `TlsOptions::check`
            // refuses longer names at connect; this keeps a malformed list
            // from ever being built regardless.
            let len = u8::try_from(proto.len())
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| config_err("an ALPN protocol name must be 1 to 255 bytes"))?;
            wire.push(len);
            wire.extend_from_slice(proto.as_bytes());
        }
        builder.set_alpn_protos(&wire).map_err(config_err)?;
    }

    Ok(builder.build())
}

/// The names of the TLS 1.3 cipher suites (RFC 8446 §B.4), which OpenSSL
/// takes apart from those of earlier versions.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
const TLS13_SUITES: [&str; 5] = [
    "TLS_AES_128_GCM_SHA256",
    "TLS_AES_256_GCM_SHA384",
    "TLS_CHACHA20_POLY1305_SHA256",
    "TLS_AES_128_CCM_SHA256",
    "TLS_AES_128_CCM_8_SHA256",
];

/// Splits a cipher suite list, separated by `:`, `,`, or spaces, into the
/// TLS 1.3 suites, named in any case, and everything else, which is left to
/// OpenSSL's cipher list syntax.
///
/// The TLS 1.3 names are recognised here rather than by OpenSSL, which
/// ignores a name it doesn't know as long as another is good. A name that
/// isn't one of them goes to the cipher list, where OpenSSL treats it the
/// same way.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
fn split_cipher_suites(spec: &str) -> (Vec<&'static str>, Vec<&str>) {
    let mut tls13 = Vec::new();
    let mut older = Vec::new();
    for name in spec.split([':', ',', ' ', '\t']).filter(|s| !s.is_empty()) {
        match TLS13_SUITES.iter().find(|s| s.eq_ignore_ascii_case(name)) {
            Some(s) => tls13.push(*s),
            None => older.push(name),
        }
    }
    (tls13, older)
}

/// Reads every certificate in a PEM file.
///
/// A file that can't be read is an `Error::Io`; one holding no certificate
/// is a configuration error.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
fn read_certs(path: &Path) -> Result<Vec<X509>> {
    let pem = std::fs::read(path).map_err(Error::Io)?;
    let certs = X509::stack_from_pem(&pem).map_err(|e| bad_file_err(path, e))?;
    // `stack_from_pem` gives an empty list, not an error, for a file with none.
    if certs.is_empty() {
        return Err(no_certificate_err(path));
    }
    Ok(certs)
}

/// Reads a private key from a PEM file, decrypting it with `password` if it
/// is encrypted. Never prompts for a password.
///
/// A file that can't be read is an `Error::Io`.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
fn read_private_key(path: &Path, password: &str) -> Result<PKey<Private>> {
    let pem = std::fs::read(path).map_err(Error::Io)?;

    // OpenSSL calls this only for an encrypted key. Giving it our callback
    // keeps its default one, which reads the terminal, from running. A
    // length of 0 refuses.
    let mut asked = false;
    let mut room = 0;
    let res = PKey::private_key_from_pem_callback(&pem, |buf| {
        asked = true;
        room = buf.len();
        Ok(match buf.get_mut(..password.len()) {
            Some(dst) => {
                dst.copy_from_slice(password.as_bytes());
                password.len()
            }
            None => 0,
        })
    });
    res.map_err(|e| {
        let why = if asked && password.is_empty() {
            "the private key is encrypted and no private_key_password is set".to_string()
        } else if asked && password.len() > room {
            format!("the private key password is longer than OpenSSL takes ({room} bytes)")
        } else {
            format!("cannot read the private key: {e}")
        };
        bad_file_err(path, why)
    })
}

/// Prepares the per-connection OpenSSL state for a connection to `host`.
///
/// OpenSSL checks the host name separately from the chain, and only per
/// connection, so `TlsOptions::verify` is applied here rather than on the
/// connector: with it off the chain is still verified but a certificate
/// naming some other host is accepted.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
pub(crate) fn openssl_ssl_for(
    connector: &SslConnector,
    tls: &crate::TlsOptions,
    host: &str,
) -> Result<openssl::ssl::Ssl> {
    let invalid = |why: &dyn std::fmt::Display| -> Error {
        let msg = format!("invalid TLS server name: {host:?} ({why})");
        TlsError::new(TlsErrorKind::InvalidServerName, msg).into()
    };
    // The `openssl` crate panics on a NUL in the name it sends (SNI).
    if host.contains('\0') {
        return Err(invalid(&"it holds a NUL character"));
    }
    // A fully qualified name may end in a dot (RFC 1034 §3.1), which
    // neither SNI (RFC 6066 §3) nor a certificate carries. OpenSSL would
    // send it and match the certificate against it, and so refuse every
    // certificate; rustls drops it, and so does this.
    let host = match host.strip_suffix('.') {
        Some("") => return Err(invalid(&"it is empty")),
        Some(name) => name,
        None => host,
    };
    let mut config = connector.configure().map_err(config_err)?;
    config.set_verify_hostname(tls.enable_server_cert_auth && tls.verify);
    config.into_ssl(host).map_err(|e| invalid(&e))
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(all(test, any(feature = "tls", feature = "smol-tls")))]
mod tests {
    use super::*;
    use rustls::CertificateError;
    use std::io;

    /// The provider is the one the features ask for. `fips` is the only one
    /// a provider reports itself; the others are told apart by a key
    /// exchange only aws-lc-rs offers.
    #[test]
    fn test_crypto_provider_follows_the_features() {
        let provider = crypto_provider();
        let has_mlkem = provider
            .kx_groups
            .iter()
            .any(|kx| kx.name() == rustls::NamedGroup::X25519MLKEM768);

        assert_eq!(provider.fips(), cfg!(feature = "fips"), "fips");
        assert_eq!(has_mlkem, !cfg!(feature = "ring"), "aws-lc-rs, not ring");
    }

    /// Only suites the provider offers can be chosen, under their rustls
    /// names, in any case. An unknown name beside a good one is passed over;
    /// a list of only unknown names is an error.
    #[test]
    fn test_filter_cipher_suites_uses_the_providers_suites() {
        use rustls::CipherSuite::*;

        let suites = crypto_provider().cipher_suites;
        let got = filter_cipher_suites(&suites, "tls13_aes_128_gcm_sha256, NO_SUCH_SUITE").unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].suite(), TLS13_AES_128_GCM_SHA256);

        for spec in [
            "NO_SUCH_SUITE",
            "NO_SUCH_SUITE TLS_AES_128_CCM_SHA256",
            " , : ",
        ] {
            let Err(Error::Tls(e)) = filter_cipher_suites(&suites, spec) else {
                panic!("{spec:?} should match nothing");
            };
            assert_eq!(e.kind(), TlsErrorKind::Config, "{spec:?}");
        }
    }

    /// The TLS 1.3 suites can be named as in RFC 8446, as OpenSSL names
    /// them, and the names separated by spaces, also as with OpenSSL. The
    /// provider's order of preference is kept.
    #[test]
    fn test_filter_cipher_suites_takes_the_standard_names() {
        use rustls::CipherSuite::*;

        let suites = crypto_provider().cipher_suites;
        let chosen = |spec| -> Vec<_> {
            filter_cipher_suites(&suites, spec)
                .unwrap()
                .iter()
                .map(|cs| cs.suite())
                .collect()
        };

        assert_eq!(
            chosen("TLS_AES_256_GCM_SHA384"),
            chosen("TLS13_AES_256_GCM_SHA384")
        );
        assert_eq!(chosen("tls_aes_256_gcm_sha384"), [TLS13_AES_256_GCM_SHA384]);

        // Mixed separators and spellings, and a TLS 1.2 suite, whose name
        // also begins `TLS_` but is left alone.
        let got = chosen(
            "TLS_CHACHA20_POLY1305_SHA256 TLS13_AES_128_GCM_SHA256,\
             TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256:  TLS_AES_256_GCM_SHA384",
        );
        let mut want = vec![
            TLS13_AES_128_GCM_SHA256,
            TLS13_AES_256_GCM_SHA384,
            TLS13_CHACHA20_POLY1305_SHA256,
            TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
        ];
        // Under `fips` the provider offers no ChaCha20.
        want.retain(|cs| suites.iter().any(|s| s.suite() == *cs));
        let order = |cs: &rustls::CipherSuite| suites.iter().position(|s| s.suite() == *cs);
        want.sort_by_key(order);
        assert_eq!(got, want);
    }

    fn kind_of(err: io::Error) -> TlsErrorKind {
        match rustls_handshake_err(err) {
            Error::Tls(e) => e.kind(),
            other => panic!("expected a TLS error, got {other:?}"),
        }
    }

    fn cert_err(err: CertificateError) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            rustls::Error::InvalidCertificate(err),
        )
    }

    /// An I/O error carrying a rustls error, as a TLS 1.3 refusal read after
    /// the handshake is, becomes a TLS error; any other error is left alone.
    #[test]
    fn test_classify_io() {
        let alert = rustls::Error::AlertReceived(rustls::AlertDescription::CertificateRequired);
        let err = classify_io(Error::Io(io::Error::new(io::ErrorKind::InvalidData, alert)));
        match err {
            Error::Tls(e) => {
                assert_eq!(e.kind(), TlsErrorKind::HandshakeFailed);
                assert!(e.message().contains("CertificateRequired"), "{e}");
            }
            other => panic!("expected a TLS error, got {other:?}"),
        }

        let err = classify_io(Error::Io(io::ErrorKind::ConnectionReset.into()));
        assert!(matches!(err, Error::Io(e) if e.kind() == io::ErrorKind::ConnectionReset));
        let err = classify_io(Error::Io(io::Error::other("not TLS")));
        assert!(matches!(err, Error::Io(_)));
        assert!(matches!(
            classify_io(Error::Disconnected),
            Error::Disconnected
        ));
    }

    #[test]
    fn test_rustls_handshake_err() {
        use TlsErrorKind::*;

        let cases = [
            (CertificateError::UnknownIssuer, UntrustedCertificate),
            (CertificateError::NotValidForName, HostnameMismatch),
            (CertificateError::Expired, CertificateExpired),
            (CertificateError::NotValidYet, CertificateNotYetValid),
            (CertificateError::Revoked, HandshakeFailed),
        ];
        for (err, kind) in cases {
            assert_eq!(kind_of(cert_err(err)), kind);
        }

        // A CA certificate presented by the server, which the verifier
        // refused, says what to do about it.
        let other = rustls::OtherError(StdArc::new(CaAsServerCert));
        match rustls_handshake_err(cert_err(CertificateError::Other(other))) {
            Error::Tls(e) => {
                assert_eq!(e.kind(), UntrustedCertificate);
                assert!(e.message().contains("add it to the trust store"), "{e}");
            }
            other => panic!("expected a TLS error, got {other:?}"),
        }

        // A rustls error that is not about the certificate, and a transport
        // failure with no rustls error in it.
        let alert = rustls::Error::AlertReceived(rustls::AlertDescription::HandshakeFailure);
        assert_eq!(
            kind_of(io::Error::new(io::ErrorKind::InvalidData, alert)),
            HandshakeFailed
        );
        assert_eq!(
            kind_of(io::ErrorKind::ConnectionReset.into()),
            HandshakeFailed
        );
    }

    // ---- Certificate and key files ----

    fn write(contents: &[u8]) -> tempfile::TempPath {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents).unwrap();
        file.into_temp_path()
    }

    // A self-signed certificate, as PEM, and its (ECDSA P-256) key, as
    // PKCS#8 PEM.
    fn cert_and_key(name: &str) -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec![name.to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        (cert.pem(), key.serialize_pem())
    }

    fn trust_opts(path: &std::path::Path) -> crate::TlsOptionsBuilder {
        let mut opts = crate::TlsOptionsBuilder::new();
        opts.disable_default_trust_store(true).trust_store(path);
        opts
    }

    fn client_opts(cert: &std::path::Path, key: &std::path::Path) -> crate::TlsOptionsBuilder {
        let mut opts = crate::TlsOptionsBuilder::new();
        opts.disable_default_trust_store(true)
            .enable_server_cert_auth(false)
            .key_store(cert)
            .private_key(key);
        opts
    }

    // The kind and message of the error building `tls` gives.
    fn tls_err(tls: &crate::TlsOptions) -> (TlsErrorKind, String) {
        match make_tls_config(tls) {
            Err(Error::Tls(e)) => (e.kind(), e.message().to_string()),
            Err(e) => panic!("expected a TLS error, got {e:?}"),
            Ok(_) => panic!("expected a TLS error, got a configuration"),
        }
    }

    // A trust store with no PEM certificate in it, a DER file among them, is
    // a configuration error naming the file, with or without the host name
    // checked, rather than a server that seems untrusted at the handshake.
    #[test]
    fn test_trust_store_with_no_certificate() {
        let (pem, _) = cert_and_key("ca.invalid");
        let der = CertificateDer::from_pem_slice(pem.as_bytes()).unwrap();
        for contents in [&b"not a certificate\n"[..], der.as_ref()] {
            let file = write(contents);
            for verify in [true, false] {
                let (kind, msg) = tls_err(&trust_opts(&file).verify(verify).finalize());
                assert_eq!(kind, TlsErrorKind::Config, "{msg}");
                assert!(msg.starts_with("no certificate found in "), "{msg}");
                assert!(msg.contains(&file.display().to_string()), "{msg}");
            }
        }
    }

    // A damaged entry in a trust store is a configuration error naming the
    // file, even with a good certificate beside it.
    #[test]
    fn test_trust_store_with_a_damaged_entry() {
        let (pem, _) = cert_and_key("ca.invalid");
        let damaged = "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n";
        let file = write(format!("{pem}{damaged}").as_bytes());
        let (kind, msg) = tls_err(&trust_opts(&file).finalize());
        assert_eq!(kind, TlsErrorKind::Config, "{msg}");
        assert!(msg.starts_with(&file.display().to_string()), "{msg}");
    }

    // A key store holding a key but no certificate is a configuration error
    // naming the file, not a missing certificate at the handshake.
    #[test]
    fn test_key_store_with_no_certificate() {
        let (_, key) = cert_and_key("client.invalid");
        let file = write(key.as_bytes());
        let (kind, msg) = tls_err(&client_opts(&file, &file).finalize());
        assert_eq!(kind, TlsErrorKind::Config, "{msg}");
        assert!(msg.starts_with("no certificate found in "), "{msg}");
    }

    // A key file with no key in it is a configuration error naming it.
    #[test]
    fn test_private_key_file_with_no_key() {
        let (cert, _) = cert_and_key("client.invalid");
        let cert = write(cert.as_bytes());
        let (kind, msg) = tls_err(&client_opts(&cert, &cert).finalize());
        assert_eq!(kind, TlsErrorKind::Config, "{msg}");
        assert!(msg.ends_with(": no private key found"), "{msg}");
    }

    // A key in the older PEM encryption is `Unsupported`, password or not,
    // with a message saying what to do. It is recognised by its markers, so
    // the encrypted contents here are made up.
    #[test]
    fn test_legacy_encrypted_private_key_is_unsupported() {
        let (cert, key) = cert_and_key("client.invalid");
        let cert = write(cert.as_bytes());
        // An encrypted SEC1 key: the base64 body would not parse, since the
        // headers precede it.
        let body: String = key.lines().filter(|l| !l.starts_with("-----")).collect();
        let legacy = format!(
            "-----BEGIN EC PRIVATE KEY-----\n\
             Proc-Type: 4,ENCRYPTED\n\
             DEK-Info: AES-256-CBC,8B1F1B0D2D0C0E3A4F5E6D7C8B9A0F1E\n\n\
             {body}\n-----END EC PRIVATE KEY-----\n"
        );
        let key = write(legacy.as_bytes());
        for password in ["", "secret"] {
            let tls = client_opts(&cert, &key)
                .private_key_password(password)
                .finalize();
            let (kind, msg) = tls_err(&tls);
            assert_eq!(kind, TlsErrorKind::Unsupported, "{msg}");
            assert!(msg.contains("encrypted"), "{msg}");
            assert!(msg.contains("openssl pkcs8"), "{msg}");
            assert!(msg.contains("`openssl` feature"), "{msg}");
        }
    }

    // A key that isn't encrypted loads whether or not a password is set, as
    // with OpenSSL, so the same options work with both backends.
    #[test]
    fn test_plain_private_key_ignores_a_password() {
        let (cert, key) = cert_and_key("client.invalid");
        let (cert, key) = (write(cert.as_bytes()), write(key.as_bytes()));
        for password in ["", "secret"] {
            let tls = client_opts(&cert, &key)
                .private_key_password(password)
                .finalize();
            make_tls_config(&tls).unwrap();
        }
        // And with no key or certificate at all.
        let tls = crate::TlsOptionsBuilder::new()
            .enable_server_cert_auth(false)
            .private_key_password("secret")
            .finalize();
        make_tls_config(&tls).unwrap();
    }

    // A verifying connect with no CA to trust is a configuration error
    // saying so, rather than a server that seems untrusted at the handshake.
    // With verification off, no CA is needed.
    #[test]
    fn test_no_trusted_ca_certificates() {
        let mut opts = crate::TlsOptionsBuilder::new();
        opts.disable_default_trust_store(true);
        for verify in [true, false] {
            let (kind, msg) = tls_err(&opts.verify(verify).finalize());
            assert_eq!(kind, TlsErrorKind::Config, "{msg}");
            assert!(msg.starts_with("no trusted CA certificates: "), "{msg}");
            assert!(msg.contains("disable_default_trust_store"), "{msg}");
        }
        make_tls_config(&opts.enable_server_cert_auth(false).finalize()).unwrap();
    }

    // A file that doesn't exist is an `Error::Io`.
    #[test]
    fn test_missing_files_are_io_errors() {
        let (cert, key) = cert_and_key("client.invalid");
        let (cert, key) = (write(cert.as_bytes()), write(key.as_bytes()));
        let missing = std::path::Path::new("/nonexistent/paho-test.pem");
        for tls in [
            trust_opts(missing).finalize(),
            client_opts(missing, &key).finalize(),
            client_opts(&cert, missing).finalize(),
        ] {
            match make_tls_config(&tls) {
                Err(Error::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotFound),
                other => panic!("expected Error::Io, got {:?}", other.err()),
            }
        }
    }

    // `ca_path` keeps every good certificate: those in a file beside an
    // unreadable one, and those in a file after a damaged entry.
    #[test]
    fn test_ca_path_keeps_what_it_can_read() {
        let (one, _) = cert_and_key("one.invalid");
        let (two, _) = cert_and_key("two.invalid");
        let dir = tempfile::tempdir().unwrap();
        let damaged = "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n";
        std::fs::write(dir.path().join("a.pem"), format!("{damaged}{one}")).unwrap();
        std::fs::write(dir.path().join("b.pem"), &two).unwrap();
        std::fs::write(dir.path().join("notes.txt"), "not a certificate").unwrap();
        // A file that opens but whose every read fails. A reader that
        // retried after each failed read used to spin here for ever.
        #[cfg(target_os = "linux")]
        std::os::unix::fs::symlink("/proc/self/mem", dir.path().join("mem.pem")).unwrap();

        let tls = crate::TlsOptionsBuilder::new()
            .disable_default_trust_store(true)
            .ca_path(dir.path())
            .finalize();
        make_tls_config(&tls).unwrap();
    }
}

#[cfg(all(test, feature = "openssl", not(feature = "tls")))]
mod openssl_tests {
    use super::*;
    use std::io::Write;

    // The number of objects in the connector's certificate store. Roots from
    // a file are loaded into the store at once; a directory is only searched
    // during a handshake, so it adds nothing here.
    #[allow(deprecated)] // `all_certificates` needs OpenSSL 3; nothing mutates the store
    fn cert_store_len(connector: &SslConnector) -> usize {
        connector.context().cert_store().objects().len()
    }

    // Wherever the system keeps a CA bundle, the default trust store holds
    // its roots, whatever directory OpenSSL was built to look in. A vendored
    // OpenSSL looks only in `/usr/local/ssl`, which most systems lack, so
    // without the probe this would be empty there. (Under `cargo test` it
    // passes either way: Cargo exports `SSL_CERT_FILE` and `SSL_CERT_DIR` to
    // the tests it runs, and OpenSSL's defaults honour them.)
    #[test]
    fn test_default_trust_store_finds_the_system_bundle() {
        if openssl_probe::probe().cert_file.is_none() {
            return; // no system bundle to find
        }
        let connector = make_openssl_config(&crate::TlsOptions::default()).unwrap();
        assert!(cert_store_len(&connector) > 0);
    }

    // With the default trust store disabled, nothing is loaded, though
    // `SslConnector::builder` loads OpenSSL's defaults on its own and the
    // environment under `cargo test` points them at the system bundle.
    #[test]
    fn test_disabled_default_trust_store_is_empty() {
        let tls = crate::TlsOptionsBuilder::new()
            .disable_default_trust_store(true)
            .finalize();
        let connector = make_openssl_config(&tls).unwrap();
        assert_eq!(cert_store_len(&connector), 0);
    }

    // With the defaults disabled, an explicit trust store is all there is.
    #[test]
    fn test_disabled_default_trust_store_keeps_the_trust_store() {
        let key = rcgen::KeyPair::generate().unwrap();
        let ca = rcgen::CertificateParams::new(vec!["test-ca".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(ca.pem().as_bytes()).unwrap();

        let tls = crate::TlsOptionsBuilder::new()
            .disable_default_trust_store(true)
            .trust_store(file.path())
            .finalize();
        let connector = make_openssl_config(&tls).unwrap();
        assert_eq!(cert_store_len(&connector), 1);
    }

    // ---- Certificates and keys, read by us rather than by OpenSSL ----

    use openssl::symm::Cipher;

    fn write(contents: &[u8]) -> tempfile::TempPath {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents).unwrap();
        file.into_temp_path()
    }

    // A self-signed certificate, as PEM, and its (ECDSA P-256) key.
    fn cert_and_key(name: &str) -> (String, PKey<Private>) {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec![name.to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let pkey = PKey::private_key_from_pem(key.serialize_pem().as_bytes()).unwrap();
        (cert.pem(), pkey)
    }

    // Options for a client certificate in one file and its key in another.
    fn client_opts(cert: &Path, key: &Path, password: &str) -> crate::TlsOptions {
        crate::TlsOptionsBuilder::new()
            .disable_default_trust_store(true)
            .key_store(cert)
            .private_key(key)
            .private_key_password(password)
            .finalize()
    }

    // The message of a configuration error, or a panic for any other result.
    fn config_msg(res: Result<SslConnector>) -> String {
        match res {
            Err(Error::Tls(e)) if e.kind() == TlsErrorKind::Config => e.message().to_string(),
            Err(e) => panic!("expected a configuration error, got {e:?}"),
            Ok(_) => panic!("expected a configuration error, got a connector"),
        }
    }

    // An encrypted key, in either PEM form, loads with its password and
    // fails without it, never asking for one on the terminal. The message
    // for a missing password comes only from our callback, so this holds
    // whether or not the test has a terminal.
    #[test]
    fn test_encrypted_private_key() {
        let (cert, key) = cert_and_key("client");
        let cert = write(cert.as_bytes());
        let cipher = Cipher::aes_256_cbc;
        let encrypted = [
            key.private_key_to_pem_pkcs8_passphrase(cipher(), b"right")
                .unwrap(),
            key.ec_key()
                .unwrap()
                .private_key_to_pem_passphrase(cipher(), b"right")
                .unwrap(),
        ];
        for pem in encrypted {
            let key = write(&pem);
            make_openssl_config(&client_opts(&cert, &key, "right")).unwrap();

            let msg = config_msg(make_openssl_config(&client_opts(&cert, &key, "")));
            assert!(msg.contains("no private_key_password is set"), "{msg}");

            for wrong in ["wrong", "ri\0ght"] {
                let msg = config_msg(make_openssl_config(&client_opts(&cert, &key, wrong)));
                assert!(msg.contains("cannot read the private key"), "{msg}");
            }

            let long = "x".repeat(2000);
            let msg = config_msg(make_openssl_config(&client_opts(&cert, &key, &long)));
            assert!(msg.contains("longer than OpenSSL takes"), "{msg}");
        }
    }

    // A key that isn't encrypted loads whether or not a password is set.
    #[test]
    fn test_plain_private_key_ignores_a_password() {
        let (cert, key) = cert_and_key("client");
        let cert = write(cert.as_bytes());
        let key = write(&key.private_key_to_pem_pkcs8().unwrap());
        make_openssl_config(&client_opts(&cert, &key, "")).unwrap();
        make_openssl_config(&client_opts(&cert, &key, "unused")).unwrap();
    }

    // A key that is not the certificate's is refused, whether it is of the
    // same type (OpenSSL refuses it) or of another (OpenSSL would file it
    // away and connect without a usable certificate).
    #[test]
    fn test_private_key_must_match_the_certificate() {
        let (cert, _) = cert_and_key("client");
        let cert = write(cert.as_bytes());
        let (_, other_ec) = cert_and_key("other");
        let rsa = PKey::from_rsa(openssl::rsa::Rsa::generate(2048).unwrap()).unwrap();
        for key in [other_ec, rsa] {
            let key = write(&key.private_key_to_pem_pkcs8().unwrap());
            let msg = config_msg(make_openssl_config(&client_opts(&cert, &key, "")));
            assert!(msg.contains("does not match the certificate"), "{msg}");
        }
    }

    // The key store sends the whole chain: the first certificate as the
    // client's own, the rest after it. It may also hold the key.
    #[test]
    fn test_key_store_holds_the_chain_and_the_key() {
        let (leaf, key) = cert_and_key("client");
        let (intermediate, _) = cert_and_key("intermediate");
        let key_pem = String::from_utf8(key.private_key_to_pem_pkcs8().unwrap()).unwrap();
        let store = write(format!("{leaf}{key_pem}{intermediate}").as_bytes());
        let tls = crate::TlsOptionsBuilder::new()
            .disable_default_trust_store(true)
            .key_store(&store)
            .finalize();
        let connector = make_openssl_config(&tls).unwrap();
        let ctx = connector.context();
        assert_eq!(ctx.extra_chain_certs().len(), 1);
        let leaf = X509::from_pem(leaf.as_bytes()).unwrap();
        assert_eq!(
            ctx.certificate().unwrap().to_der().unwrap(),
            leaf.to_der().unwrap()
        );
    }

    // A file with no certificate in it, as a trust store or a key store,
    // is a configuration error rather than an empty list.
    #[test]
    fn test_file_with_no_certificate() {
        let (_, key) = cert_and_key("client");
        let key = write(&key.private_key_to_pem_pkcs8().unwrap());
        for tls in [
            crate::TlsOptionsBuilder::new().trust_store(&key).finalize(),
            client_opts(&key, &key, ""),
        ] {
            let msg = config_msg(make_openssl_config(&tls));
            assert!(msg.contains("no certificate found"), "{msg}");
        }
    }

    // A file that isn't there is an I/O error, as with rustls, whichever
    // option names it.
    #[test]
    fn test_missing_files_are_io_errors() {
        let (cert, key) = cert_and_key("client");
        let cert = write(cert.as_bytes());
        let key = write(&key.private_key_to_pem_pkcs8().unwrap());
        let missing = Path::new("/nonexistent/paho-test.pem");
        for tls in [
            crate::TlsOptionsBuilder::new()
                .trust_store(missing)
                .finalize(),
            client_opts(missing, &key, ""),
            client_opts(&cert, missing, ""),
            client_opts(&cert, missing, "password"),
        ] {
            let res = make_openssl_config(&tls);
            assert!(matches!(res, Err(Error::Io(_))), "{tls:?}: {:?}", res.err());
        }
    }

    // A path that isn't UTF-8 is read like any other. The `openssl` crate's
    // path functions would panic on it. Not on macOS and iOS, whose file
    // systems refuse such a name (EILSEQ), so that it can't arise there.
    #[cfg(all(unix, not(target_vendor = "apple")))]
    #[test]
    fn test_non_utf8_path() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
        let (cert, key) = cert_and_key("client");
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join(OsStr::from_bytes(b"cert-\xff.pem"));
        let key_path = dir.path().join(OsStr::from_bytes(b"key-\xff.pem"));
        std::fs::write(&cert_path, &cert).unwrap();
        std::fs::write(&key_path, key.private_key_to_pem_pkcs8().unwrap()).unwrap();

        make_openssl_config(&client_opts(&cert_path, &key_path, "")).unwrap();
        let tls = crate::TlsOptionsBuilder::new()
            .disable_default_trust_store(true)
            .trust_store(&cert_path)
            .finalize();
        let connector = make_openssl_config(&tls).unwrap();
        assert_eq!(cert_store_len(&connector), 1);
    }

    // One list is split between OpenSSL's two: TLS 1.3 suites, in any case
    // and with any of the separators, and the rest, kept as written.
    #[test]
    fn test_split_cipher_suites() {
        let (tls13, older) =
            split_cipher_suites("tls_aes_256_gcm_sha384:HIGH, !aNULL TLS_CHACHA20_POLY1305_SHA256");
        assert_eq!(
            tls13,
            ["TLS_AES_256_GCM_SHA384", "TLS_CHACHA20_POLY1305_SHA256"]
        );
        assert_eq!(older, ["HIGH", "!aNULL"]);

        // A name that only looks like a TLS 1.3 suite is the cipher list's.
        let (tls13, older) = split_cipher_suites("TLS_AES_999_SHA:");
        assert!(tls13.is_empty());
        assert_eq!(older, ["TLS_AES_999_SHA"]);
    }

    // A list where nothing matches is refused, whether or not its names
    // look like TLS 1.3 suites; one of each builds.
    #[test]
    fn test_cipher_suites_must_match_something() {
        let opts = |suites: &str| {
            crate::TlsOptionsBuilder::new()
                .enabled_cipher_suites(suites)
                .finalize()
        };
        for bad in [
            "TLS_AES_999_SHA",
            "NO-SUCH-CIPHER",
            "TLS_AES_999_SHA:NO-SUCH",
        ] {
            config_msg(make_openssl_config(&opts(bad)));
        }
        make_openssl_config(&opts("TLS_AES_128_GCM_SHA256")).unwrap();
        make_openssl_config(&opts("ECDHE-ECDSA-AES128-GCM-SHA256")).unwrap();
    }

    // A NUL in the host name, which goes out as the server name, is an
    // error, not a panic in the `openssl` crate.
    #[test]
    fn test_nul_in_host_name() {
        let tls = crate::TlsOptions::default();
        let connector = make_openssl_config(&tls).unwrap();
        let res = openssl_ssl_for(&connector, &tls, "broker\0.example");
        assert!(
            matches!(&res, Err(Error::Tls(e)) if e.kind() == TlsErrorKind::InvalidServerName),
            "{:?}",
            res.err()
        );
        openssl_ssl_for(&connector, &tls, "broker.example").unwrap();
    }

    // A NUL in the cipher list is an error, not a panic in the `openssl`
    // crate, even if `TlsOptions::check` was passed over.
    #[test]
    fn test_nul_in_cipher_list() {
        let tls = crate::TlsOptionsBuilder::new()
            .enabled_cipher_suites("HIGH\0:!aNULL")
            .finalize();
        let msg = config_msg(make_openssl_config(&tls));
        assert!(msg.contains("NUL"), "{msg}");
    }
}
