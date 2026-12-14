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
use openssl::ssl::{
    SslConnector, SslFiletype, SslMethod, SslRef, SslVerifyMode, SslVersion as OpenSslProtoVersion,
};
#[cfg(any(feature = "tls", feature = "smol-tls"))]
use std::sync::Arc as StdArc;

use crate::{Error, Result, TlsError, TlsErrorKind};

#[cfg(any(feature = "tls", feature = "smol-tls"))]
type TlsResult<T> = std::result::Result<T, rustls::Error>;

/// An error for `TlsOptions` that cannot be turned into a configuration.
pub(crate) fn config_err(msg: impl ToString) -> Error {
    TlsError::new(TlsErrorKind::Config, msg.to_string()).into()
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
#[cfg(all(feature = "openssl", not(feature = "tls")))]
pub(crate) fn openssl_handshake_err(ssl: &SslRef, err: openssl::ssl::Error) -> Error {
    let result = ssl.verify_result();
    let kind = match result.as_raw() {
        // UNABLE_TO_GET_ISSUER_CERT, DEPTH_ZERO_SELF_SIGNED_CERT,
        // SELF_SIGNED_CERT_IN_CHAIN, UNABLE_TO_GET_ISSUER_CERT_LOCALLY,
        // UNABLE_TO_VERIFY_LEAF_SIGNATURE, CERT_UNTRUSTED
        2 | 18 | 19 | 20 | 21 | 27 => TlsErrorKind::UntrustedCertificate,
        // HOSTNAME_MISMATCH, IP_ADDRESS_MISMATCH
        62 | 64 => TlsErrorKind::HostnameMismatch,
        // CERT_HAS_EXPIRED
        10 => TlsErrorKind::CertificateExpired,
        // CERT_NOT_YET_VALID
        9 => TlsErrorKind::CertificateNotYetValid,
        _ => TlsErrorKind::HandshakeFailed,
    };
    let message = match kind {
        TlsErrorKind::HandshakeFailed => err.to_string(),
        _ => format!("{err}: {}", result.error_string()),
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

/// A verifier that checks the certificate chain in full but tolerates a
/// name that does not match the host connected to.
///
/// Used when `TlsOptions::verify` is `false` while
/// `enable_server_cert_auth` is `true`: the certificate must still be issued
/// by a trusted CA, be in date, and be valid for its purpose — only the
/// identity check is waived. That is the case for a broker reached by an
/// address its certificate does not name: an IP address, a tunnel, a test
/// rig whose certificate says `localhost`.
///
/// It is a real weakening — any host holding *any* certificate from a
/// trusted CA is accepted — so it is worth less than it looks and should be
/// a deliberate choice.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
#[derive(Debug)]
struct NoHostnameVerifier(StdArc<rustls::client::WebPkiServerVerifier>);

#[cfg(any(feature = "tls", feature = "smol-tls"))]
impl rustls::client::danger::ServerCertVerifier for NoHostnameVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> TlsResult<rustls::client::danger::ServerCertVerified> {
        use rustls::CertificateError::{NotValidForName, NotValidForNameContext};
        use rustls::Error::InvalidCertificate;

        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            // The one failure this verifier exists to tolerate.
            Err(InvalidCertificate(NotValidForName | NotValidForNameContext { .. })) => {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> TlsResult<rustls::client::danger::HandshakeSignatureValid> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> TlsResult<rustls::client::danger::HandshakeSignatureValid> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// Filters the ring provider's default cipher suites to those named in `spec`.
///
/// `spec` is a colon- or comma-separated list of rustls suite names, e.g.
/// `"TLS13_AES_256_GCM_SHA384:TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"`.
/// Matching is case-insensitive.  Returns an error if no names in `spec` match
/// any suite offered by the ring provider.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn filter_cipher_suites(spec: &str) -> Result<Vec<rustls::SupportedCipherSuite>> {
    let provider = rustls::crypto::ring::default_provider();
    let requested: std::collections::HashSet<String> = spec
        .split([':', ','])
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();

    let filtered: Vec<rustls::SupportedCipherSuite> = provider
        .cipher_suites
        .iter()
        .filter(|cs| {
            let name = format!("{:?}", cs.suite()).to_ascii_uppercase();
            requested.contains(&name)
        })
        .copied()
        .collect();

    if filtered.is_empty() {
        return Err(config_err(format!(
            "no recognized cipher suites in '{spec}'; \
            use rustls names such as TLS13_AES_256_GCM_SHA384"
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
///   [`load_private_key`].
/// * `enable_server_cert_auth` — when `false`, installs [`NoCertVerifier`].
/// * `version` — selects allowed TLS protocol versions; TLS 1.0 and 1.1
///   are not supported by rustls and fall back to TLS 1.2 with a warning.
/// * `enabled_cipher_suites` — colon/comma list of rustls suite names;
///   empty string keeps all defaults.
/// * `protos` — ALPN protocol list.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
pub(crate) fn make_tls_config(tls: &crate::TlsOptions) -> Result<StdArc<rustls::ClientConfig>> {
    use crate::TlsVersion;
    use rustls::RootCertStore;
    use std::io::BufReader;

    // ---- Root certificate store ----
    let mut root_store = RootCertStore::empty();

    if !tls.disable_default_trust_store {
        let native_certs = rustls_native_certs::load_native_certs().map_err(Error::Io)?;
        for cert in native_certs {
            let _ = root_store.add(cert);
        }
    }

    if !tls.trust_store.as_os_str().is_empty() {
        let f = std::fs::File::open(&tls.trust_store).map_err(Error::Io)?;
        let mut r = BufReader::new(f);
        for cert in rustls_pemfile::certs(&mut r) {
            root_store
                .add(cert.map_err(Error::Io)?)
                .map_err(config_err)?;
        }
    }

    // ca_path: load every file in the directory as PEM; silently skip
    // non-PEM / unreadable files so mixed-content directories work.
    if !tls.ca_path.as_os_str().is_empty() {
        for entry in std::fs::read_dir(&tls.ca_path).map_err(Error::Io)? {
            let path = entry.map_err(Error::Io)?.path();
            if path.is_file()
                && let Ok(f) = std::fs::File::open(&path)
            {
                let mut r = BufReader::new(f);
                for cert in rustls_pemfile::certs(&mut r).flatten() {
                    let _ = root_store.add(cert);
                }
            }
        }
    }

    // ---- Crypto provider (cipher suites) ----
    let mut provider = rustls::crypto::ring::default_provider();
    if !tls.enabled_cipher_suites.is_empty() {
        provider.cipher_suites = filter_cipher_suites(&tls.enabled_cipher_suites)?;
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
        (true, true) => builder.with_root_certificates(root_store),
        (true, false) => {
            let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(
                StdArc::new(root_store),
                provider_arc.clone(),
            )
            .build()
            .map_err(config_err)?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(StdArc::new(NoHostnameVerifier(inner)))
        }
    };

    // ---- Client authentication ----
    let mut config = if !tls.key_store.as_os_str().is_empty() {
        let cert_f = std::fs::File::open(&tls.key_store).map_err(Error::Io)?;
        let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(cert_f))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(Error::Io)?;

        let key_path = if !tls.private_key.as_os_str().is_empty() {
            &tls.private_key
        } else {
            &tls.key_store
        };
        let key = load_private_key(key_path, &tls.private_key_password)?;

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

/// How to turn a key that rustls cannot read into one that it can.
#[cfg(any(feature = "tls", feature = "smol-tls"))]
const CONVERT_KEY: &str = "convert it with `openssl pkcs8 -topk8 -v2 aes-256-cbc`";

/// Reads the client's private key from a PEM file for rustls.
///
/// rustls takes only plaintext keys. With the `encrypted-keys` feature, an
/// encrypted PKCS#8 key (`-----BEGIN ENCRYPTED PRIVATE KEY-----`, PBES2 with
/// PBKDF2 (HMAC-SHA-1 or SHA-2) or scrypt and AES-CBC or 3DES-CBC: what
/// `openssl pkcs8 -topk8 -v2 aes-256-cbc` writes, and the default of
/// OpenSSL 3) is decrypted here with `password`; see [`decrypt_private_key`].
/// Without the feature it is refused, with an error that names the feature.
/// A key that is not encrypted is used as it is, whether or not a password is
/// set, as OpenSSL does.
///
/// Errors (all [`Error::Tls`]): an encrypted key without a password, or one
/// the password does not decrypt, is [`TlsErrorKind::Config`]; an encrypted
/// key without the `encrypted-keys` feature, the legacy OpenSSL encryption
/// (`Proc-Type: 4,ENCRYPTED` headers) and the PBES1 / PKCS#12 schemes are
/// [`TlsErrorKind::Unsupported`].
#[cfg(any(feature = "tls", feature = "smol-tls"))]
fn load_private_key(
    path: &std::path::Path,
    password: &str,
) -> Result<rustls::pki_types::PrivateKeyDer<'static>> {
    const BEGIN: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----";

    let pem = std::fs::read(path).map_err(Error::Io)?;
    // PEM is ASCII; anything else around the blocks does not matter here.
    let text = String::from_utf8_lossy(&pem);

    if let Some(start) = text.find(BEGIN) {
        return decrypt_private_key(&text[start..], password);
    }

    if text.contains("Proc-Type: 4,ENCRYPTED") {
        return Err(TlsError::new(
            TlsErrorKind::Unsupported,
            format!(
                "the private key uses the legacy OpenSSL encryption \
                 (Proc-Type: 4,ENCRYPTED), which rustls cannot read; {CONVERT_KEY}"
            ),
        )
        .into());
    }

    rustls_pemfile::private_key(&mut pem.as_slice())
        .map_err(Error::Io)?
        .ok_or_else(|| config_err("no private key found in key store"))
}

/// Refuses an encrypted PKCS#8 key: decrypting it takes the `encrypted-keys`
/// feature, which this build does not have.
#[cfg(all(
    any(feature = "tls", feature = "smol-tls"),
    not(feature = "encrypted-keys")
))]
fn decrypt_private_key(
    _pem: &str,
    _password: &str,
) -> Result<rustls::pki_types::PrivateKeyDer<'static>> {
    Err(TlsError::new(
        TlsErrorKind::Unsupported,
        "the private key is encrypted, which rustls cannot read: enable the \
         `encrypted-keys` feature of paho-mqtt to decrypt it with the private \
         key password, or decrypt it beforehand with \
         `openssl pkcs8 -in encrypted.pem -out plain.pem`",
    )
    .into())
}

/// Decrypts an encrypted PKCS#8 key with `password`. `pem` starts at the
/// key's `-----BEGIN ENCRYPTED PRIVATE KEY-----` line.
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
    pem: &str,
    password: &str,
) -> Result<rustls::pki_types::PrivateKeyDer<'static>> {
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    const END: &str = "-----END ENCRYPTED PRIVATE KEY-----";

    if password.is_empty() {
        return Err(config_err(
            "the private key is encrypted, but no private key password is set",
        ));
    }
    let end = pem
        .find(END)
        .map(|i| i + END.len())
        .ok_or_else(|| config_err("the encrypted private key has no END line"))?;
    let (_, der) = pkcs8::der::pem::decode_vec(&pem.as_bytes()[..end])
        .map_err(|e| config_err(format!("the encrypted private key is not valid PEM: {e}")))?;
    // A scheme pkcs5 does not know at all (such as the PKCS#12 PBEs of
    // `openssl pkcs8 -topk8` in OpenSSL 1.x) fails already here.
    let info = pkcs8::EncryptedPrivateKeyInfoRef::try_from(der.as_slice()).map_err(|e| {
        TlsError::new(
            TlsErrorKind::Unsupported,
            format!(
                "the encrypted private key is not PKCS#8 with a supported \
                 encryption scheme ({e}); {CONVERT_KEY}"
            ),
        )
    })?;
    // Decrypted with the scheme itself rather than `info.decrypt()`: that
    // returns a `SecretDocument`, which gives its bytes out only by copy,
    // while rustls wants to own them.
    let key = info
        .encryption_algorithm
        .decrypt(password, info.encrypted_data.as_ref())
        .map_err(|e| match e {
            pkcs8::pkcs5::Error::UnsupportedAlgorithm { .. }
            | pkcs8::pkcs5::Error::NoPbes1CryptSupport => TlsError::new(
                TlsErrorKind::Unsupported,
                format!(
                    "the private key's encryption scheme is not supported \
                     (PBES2 with AES-CBC or 3DES-CBC is); {CONVERT_KEY}"
                ),
            )
            .into(),
            _ => config_err("the private key could not be decrypted: wrong private key password?"),
        })?;
    // A wrong password usually fails above, on the padding; when the padding
    // happens to come out right, what was decrypted is not a key.
    if pkcs8::PrivateKeyInfoRef::try_from(key.as_slice()).is_err() {
        return Err(config_err(
            "the private key could not be decrypted: wrong private key password?",
        ));
    }
    Ok(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key)))
}

/// Builds an OpenSSL [`SslConnector`] from [`TlsOptions`](crate::TlsOptions).
///
/// Maps all applicable `TlsOptions` fields to the OpenSSL API:
///
/// * `trust_store` — CA certificate file (PEM).
/// * `ca_path` — directory of CA certificate files.
/// * `key_store` / `private_key` — client certificate and private key (PEM).
/// * `private_key_password` — password for an encrypted private key.
/// * `enable_server_cert_auth` — when `false`, disables peer verification.
/// * `version` — minimum TLS protocol version.
/// * `enabled_cipher_suites` — OpenSSL cipher list string (TLS 1.2 and below).
/// * `protos` — ALPN protocol list.
/// * `disable_default_trust_store` — when `true`, skips loading system CA.
#[cfg(all(feature = "openssl", not(feature = "tls")))]
pub(crate) fn make_openssl_config(tls: &crate::TlsOptions) -> Result<openssl::ssl::SslConnector> {
    let mut builder = SslConnector::builder(SslMethod::tls_client()).map_err(config_err)?;

    // Server certificate verification
    builder.set_verify(if tls.enable_server_cert_auth {
        SslVerifyMode::PEER
    } else {
        SslVerifyMode::NONE
    });

    // System CA certificates
    if !tls.disable_default_trust_store {
        builder.set_default_verify_paths().map_err(config_err)?;
    }

    // Explicit CA certificate file
    if !tls.trust_store.as_os_str().is_empty() {
        builder.set_ca_file(&tls.trust_store).map_err(config_err)?;
    }

    // CA certificate directory — load every certificate in each PEM file,
    // as the rustls backend does (a bundle holds several); silently skip
    // non-PEM files.
    if !tls.ca_path.as_os_str().is_empty() {
        for entry in std::fs::read_dir(&tls.ca_path).map_err(Error::Io)? {
            let path = entry.map_err(Error::Io)?.path();
            if path.is_file()
                && let Ok(pem) = std::fs::read(&path)
                && let Ok(certs) = openssl::x509::X509::stack_from_pem(&pem)
            {
                for cert in certs {
                    let _ = builder.cert_store_mut().add_cert(cert);
                }
            }
        }
    }

    // Cipher suite list (OpenSSL format, applies to TLS 1.2 and below)
    if !tls.enabled_cipher_suites.is_empty() {
        builder
            .set_cipher_list(&tls.enabled_cipher_suites)
            .map_err(config_err)?;
    }

    // Minimum TLS protocol version
    let min_ver = match tls.version {
        crate::TlsVersion::Default | crate::TlsVersion::Tls1_2 => Some(OpenSslProtoVersion::TLS1_2),
        crate::TlsVersion::Tls1_0 => Some(OpenSslProtoVersion::TLS1),
        crate::TlsVersion::Tls1_1 => Some(OpenSslProtoVersion::TLS1_1),
    };
    builder.set_min_proto_version(min_ver).map_err(config_err)?;

    // Client certificate and private key
    if !tls.key_store.as_os_str().is_empty() {
        builder
            .set_certificate_file(&tls.key_store, SslFiletype::PEM)
            .map_err(config_err)?;
        let key_path = if !tls.private_key.as_os_str().is_empty() {
            &tls.private_key
        } else {
            &tls.key_store
        };
        // The key is read here, never by OpenSSL's default password callback:
        // for an encrypted key without a password, that one asks on the
        // console, and the connect waits for it.
        let pem = std::fs::read(key_path).map_err(Error::Io)?;
        let password = &tls.private_key_password;
        let key = if password.is_empty() {
            openssl::pkey::PKey::private_key_from_pem_callback(&pem, |_| Ok(0)).map_err(|e| {
                if String::from_utf8_lossy(&pem).contains("ENCRYPTED") {
                    config_err("the private key is encrypted, but no private key password is set")
                } else {
                    config_err(e)
                }
            })?
        } else if password.contains('\0') {
            return Err(config_err(
                "the private key password contains a NUL character",
            ));
        } else {
            openssl::pkey::PKey::private_key_from_pem_passphrase(&pem, password.as_bytes())
                .map_err(config_err)?
        };
        builder.set_private_key(&key).map_err(config_err)?;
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
    let mut config = connector.configure().map_err(config_err)?;
    config.set_verify_hostname(tls.enable_server_cert_auth && tls.verify);
    config.into_ssl(host).map_err(|e| {
        let msg = format!("invalid TLS server name: {host} ({e})");
        TlsError::new(TlsErrorKind::InvalidServerName, msg).into()
    })
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(all(test, any(feature = "tls", feature = "smol-tls")))]
mod tests {
    use super::*;
    use rustls::CertificateError;
    use std::io;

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
}
