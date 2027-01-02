// tls_options.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

/*******************************************************************************
 * Copyright (c) 2017-2027 Frank Pagliughi <fpagliughi@mindspring.com>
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

use crate::connect_options::Redacted;
use std::{
    fmt,
    path::{Path, PathBuf},
};

#[cfg(any(feature = "tokio", feature = "smol"))]
use std::sync::Arc;

#[cfg(any(feature = "tokio", feature = "smol"))]
use crate::{AsyncClient, TlsError, TlsErrorCallback};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// The lowest TLS version a connection may use.
///
/// The newest version both ends support is negotiated, so this sets a floor,
/// not the version.
///
/// The enum is `#[non_exhaustive]`, so that a later TLS version can be added
/// without a breaking change: a `match` on it needs a wildcard arm.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TlsVersion {
    /// The library's default, TLS 1.2.
    #[default]
    Default,
    /// TLS version 1.0.
    ///
    /// rustls doesn't support TLS 1.0 or 1.1, and uses TLS 1.2 instead, with
    /// a warning in the log. OpenSSL 3 supports them, but refuses their
    /// cipher suites at its default security level: add `@SECLEVEL=0` to
    /// [`enabled_cipher_suites`](TlsOptionsBuilder::enabled_cipher_suites),
    /// and the server must allow them too.
    Tls1_0,
    /// TLS version 1.1; see [`Tls1_0`](Self::Tls1_0).
    Tls1_1,
    /// TLS version 1.2
    Tls1_2,
    /// TLS version 1.3: a server that offers only TLS 1.2 is refused.
    Tls1_3,
}

// The v1.x spellings of the version variants.
#[allow(non_upper_case_globals)]
impl TlsVersion {
    /// TLS version 1.0
    #[deprecated(since = "2.0.0", note = "renamed to `TlsVersion::Tls1_0`")]
    pub const Tls_1_0: Self = Self::Tls1_0;
    /// TLS version 1.1
    #[deprecated(since = "2.0.0", note = "renamed to `TlsVersion::Tls1_1`")]
    pub const Tls_1_1: Self = Self::Tls1_1;
    /// TLS version 1.2
    #[deprecated(since = "2.0.0", note = "renamed to `TlsVersion::Tls1_2`")]
    pub const Tls_1_2: Self = Self::Tls1_2;
}

/// The v1.x name of [`TlsOptions`].
#[deprecated(since = "2.0.0", note = "renamed to `TlsOptions`")]
pub type SslOptions = TlsOptions;

/// The v1.x name of [`TlsOptionsBuilder`].
#[deprecated(since = "2.0.0", note = "renamed to `TlsOptionsBuilder`")]
pub type SslOptionsBuilder = TlsOptionsBuilder;

/// The v1.x name of [`TlsVersion`].
#[deprecated(since = "2.0.0", note = "renamed to `TlsVersion`")]
pub type SslVersion = TlsVersion;

/////////////////////////////////////////////////////////////////////////////
//                              TlsOptions
/////////////////////////////////////////////////////////////////////////////

/// The options for TLS socket connections to the broker.
///
/// [`TlsOptions::default()`](Self::default) verifies the broker: both
/// [`enable_server_cert_auth`](Self::enable_server_cert_auth) and
/// [`verify`](Self::verify) start `true`. The v1.x client checked the
/// chain by default but not the host name; `verify(false)` restores that.
///
/// The type is `#[non_exhaustive]`, so that a field can be added without a
/// breaking change: outside this crate, start from the builder or
/// [`Default`] and set the public fields, rather than writing a struct
/// literal.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[derive(Clone)]
//
// The `serde` defaults are given field by field, and not for the struct from
// `Default`: that would move fields out of a default value, which `Drop`
// (it wipes the password) rules out. A field with no default would be
// required in the input, so each new field needs one; the tests deserialize
// `{}` to catch one that is missing.
#[non_exhaustive]
pub struct TlsOptions {
    /// File name of the trust store, if any.
    ///
    /// This and the other file names, and the password, are `None` when not
    /// set. [`check`](Self::check) refuses `Some` holding an empty value;
    /// the builder's setters turn an empty one into `None`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub trust_store: Option<PathBuf>,
    /// File name of the client's certificate chain, leaf first, if any; see
    /// [`TlsOptionsBuilder::key_store`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub key_store: Option<PathBuf>,
    /// File name for the private key, if not in key store.
    #[cfg_attr(feature = "serde", serde(default))]
    pub private_key: Option<PathBuf>,
    /// Password for the private key, if any; see
    /// [`TlsOptionsBuilder::private_key_password`].
    ///
    /// Wiped from memory when the options are dropped, as is each clone's
    /// copy. That shortens how long the password stays in memory, no more:
    /// the string it was set from is the application's to wipe, and the
    /// client keeps a copy of the options for as long as it may reconnect.
    /// With `serde`, the password is serialized as it is.
    #[cfg_attr(feature = "serde", serde(default))]
    pub private_key_password: Option<String>,
    /// The cipher suites the client offers, empty for the backend's
    /// defaults; see [`TlsOptionsBuilder::enabled_cipher_suites`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub enabled_cipher_suites: String,
    /// Whether to enable verification of the server certificate.
    ///
    /// Defaults to `true`. Turning it off accepts *any* certificate from
    /// *any* issuer, which also makes [`verify`](Self::verify) irrelevant;
    /// it exists for test rigs, not for production.
    #[cfg_attr(feature = "serde", serde(default = "enabled"))]
    pub enable_server_cert_auth: bool,
    /// The lowest TLS version to use; see [`TlsVersion`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub version: TlsVersion,
    /// Whether the broker's certificate must name the host connected to.
    ///
    /// Independent of [`enable_server_cert_auth`](Self::enable_server_cert_auth),
    /// which decides whether the certificate chain is checked at all. With
    /// the chain checked and this off, the certificate must still come from
    /// a trusted CA and be in date, but may name some other host — for a
    /// broker reached by IP address, through a tunnel, or on a test rig.
    ///
    /// Defaults to `true`. Turning it off is a real weakening: any host
    /// holding any certificate from a trusted CA is then accepted.
    #[cfg_attr(feature = "serde", serde(default = "enabled"))]
    pub verify: bool,
    /// A directory of CA certificates, if specified; see
    /// [`TlsOptionsBuilder::ca_path`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub ca_path: Option<PathBuf>,
    /// The TLS error callback.
    ///
    /// Called with the error whenever a connection attempt fails with
    /// [`Error::Tls`](crate::Error::Tls): a refused handshake, or TLS
    /// options that could not be turned into a configuration. A connect to a
    /// list of servers calls it once for each server that fails this way.
    ///
    /// A TLS 1.3 server refuses a client certificate only after the
    /// handshake has finished (RFC 8446 §2), and the client reads the
    /// refusal while waiting for CONNACK; that is a TLS failure too. If the
    /// server closes the connection before the client reads its alert,
    /// though, the operating system may report the connection reset
    /// instead, and the attempt fails with [`Error::Io`](crate::Error::Io)
    /// without a call.
    ///
    /// Skipped by `serde`: a callback is code, not configuration, so it is
    /// absent from a deserialized value and must be set again.
    ///
    /// Present only with a runtime feature (`tokio` or `smol`), the callback
    /// taking the client that failed to connect.
    #[cfg_attr(feature = "serde", serde(skip))]
    #[cfg(any(feature = "tokio", feature = "smol"))]
    pub on_tls_error: Option<Arc<TlsErrorCallback>>,

    /// Don't load the default TLS CA certificates.
    ///
    /// Leaves the trust store holding only what
    /// [`trust_store`](Self::trust_store) and [`ca_path`](Self::ca_path)
    /// put there, so a broker presenting a certificate from a public CA is
    /// not accepted just because the system trusts that CA.
    //
    // Pre-shared keys (the v1.x `ssl_psk` callback) are not supported.
    // rustls, the default backend, does not expose external PSKs at all;
    // implementing them for OpenSSL alone would mean an option that silently
    // does nothing on the backend most builds use. Deferred past 2.0.
    #[cfg_attr(feature = "serde", serde(default))]
    pub disable_default_trust_store: bool,
    /// The list of ALPN protocols available to be negotiated.
    #[cfg_attr(feature = "serde", serde(default))]
    pub protos: Vec<String>,
}

/// The `serde` default of the two verification switches: on. A field left
/// out of the input must not turn verification off.
#[cfg(feature = "serde")]
fn enabled() -> bool {
    true
}

impl Default for TlsOptions {
    /// The default options, which verify the broker's certificate.
    ///
    /// Both verification switches start `true`: the chain is checked against
    /// the trust store, and the certificate must name the host connected to.
    /// This is what the v1.x client did (`enableServerCertAuth = 1`), and a
    /// derived `Default` would silently do the opposite.
    ///
    /// Every field is named rather than delegating to a derive, so that a
    /// field added later cannot default to something unsafe by omission.
    fn default() -> Self {
        Self {
            trust_store: None,
            key_store: None,
            private_key: None,
            private_key_password: None,
            enabled_cipher_suites: String::new(),
            enable_server_cert_auth: true,
            version: TlsVersion::Default,
            verify: true,
            ca_path: None,
            #[cfg(any(feature = "tokio", feature = "smol"))]
            on_tls_error: None,
            disable_default_trust_store: false,
            protos: Vec::new(),
        }
    }
}

impl TlsOptions {
    /// Creates a new, default, set of TLS options.
    ///
    /// These verify the broker's certificate; see
    /// [`default`](Self::default).
    pub fn new() -> Self {
        Self::default()
    }

    /// Gets the path to the trust store, or `None` if none is set.
    ///
    /// Like the other getters, it borrows from the options rather than
    /// copying; v1.x's returned an owned `PathBuf`, empty when not set.
    /// Call `.map(Path::to_path_buf)` for one to keep.
    pub fn trust_store(&self) -> Option<&Path> {
        self.trust_store.as_deref()
    }

    /// Gets the path to the key store, or `None` if none is set.
    pub fn key_store(&self) -> Option<&Path> {
        self.key_store.as_deref()
    }

    /// Gets the path to the private key, or `None` if none is set.
    pub fn private_key(&self) -> Option<&Path> {
        self.private_key.as_deref()
    }

    /// Gets the list of enabled cipher suites, empty for the backend's
    /// defaults.
    pub fn enabled_cipher_suites(&self) -> &str {
        &self.enabled_cipher_suites
    }

    /// Gets whether the server's certificate chain is verified.
    pub fn enable_server_cert_auth(&self) -> bool {
        self.enable_server_cert_auth
    }

    /// Gets the path to a directory of trusted certificates, or `None` if
    /// none is set.
    pub fn ca_path(&self) -> Option<&Path> {
        self.ca_path.as_deref()
    }

    /// Gets whether the platform's default trust store is suppressed.
    pub fn is_default_trust_store_disabled(&self) -> bool {
        self.disable_default_trust_store
    }

    /// Gets the ALPN protocols to offer, in order of preference.
    ///
    /// This replaces v1.x's `alpn_proto_vec()`, which returned the protocol
    /// list already encoded in the wire format that OpenSSL wanted. Nothing
    /// here keeps that encoded form, so the names are returned as given.
    pub fn alpn_protos(&self) -> &[String] {
        &self.protos
    }

    /// Checks for options that cannot work, so that they can be tested
    /// before connecting. [`ConnectOptions::check`](crate::ConnectOptions::check),
    /// and so `connect()`, makes the same checks, failing with
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument), rather than
    /// each connection attempt failing, or the option being ignored:
    ///
    /// - a file name or password set to an empty value (`Some` of an empty
    ///   path or string), which names nothing: leave it `None` instead;
    /// - a `private_key` without the `key_store` holding the certificate it
    ///   belongs to, which the TLS backends would otherwise pass over in
    ///   silence and connect without a client certificate;
    /// - an ALPN protocol name that is empty or longer than 255 bytes, which
    ///   the wire format cannot carry (RFC 7301 §3.1);
    /// - a NUL character in the cipher suite list, which OpenSSL takes as a
    ///   C string.
    ///
    /// It does not read the certificate and key files: they are read for
    /// each connection attempt, so that a client that stays up picks up
    /// renewed ones, and a file that can't be read fails that attempt.
    pub fn check(&self) -> crate::Result<()> {
        use crate::Error;
        for (name, path) in [
            ("trust_store", &self.trust_store),
            ("key_store", &self.key_store),
            ("private_key", &self.private_key),
            ("ca_path", &self.ca_path),
        ] {
            if path.as_ref().is_some_and(|p| p.as_os_str().is_empty()) {
                return Err(Error::InvalidArgument(format!(
                    "the TLS option {name} is set to an empty path; leave it None instead"
                )));
            }
        }
        if self
            .private_key_password
            .as_ref()
            .is_some_and(String::is_empty)
        {
            return Err(Error::InvalidArgument(
                "the TLS private key password is set to an empty string; leave it None instead"
                    .into(),
            ));
        }
        if self.private_key.is_some() && self.key_store.is_none() {
            return Err(Error::InvalidArgument(
                "TLS options name a private key but no key store (client certificate) for it"
                    .into(),
            ));
        }
        if let Some(p) = self.protos.iter().find(|p| p.is_empty() || p.len() > 255) {
            return Err(Error::InvalidArgument(format!(
                "ALPN protocol names must be 1 to 255 bytes; one is {}",
                p.len()
            )));
        }
        if self.enabled_cipher_suites.contains('\0') {
            return Err(Error::InvalidArgument(
                "the TLS cipher suite list holds a NUL character".into(),
            ));
        }
        Ok(())
    }
}

impl Drop for TlsOptions {
    /// Wipes the private key password.
    fn drop(&mut self) {
        use zeroize::Zeroize;
        self.private_key_password.zeroize();
    }
}

impl fmt::Debug for TlsOptions {
    /// Written by hand to leave out the callback, and to keep the private
    /// key password out of logs: it shows as `<redacted>` when set and `""`
    /// when not, so the output still says whether there is one.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Every field is listed, so that a new one is a compile error here
        // until it is decided whether it can hold a secret.
        let Self {
            trust_store,
            key_store,
            private_key,
            private_key_password,
            enabled_cipher_suites,
            enable_server_cert_auth,
            version,
            verify,
            ca_path,
            #[cfg(any(feature = "tokio", feature = "smol"))]
                on_tls_error: _,
            disable_default_trust_store,
            protos,
        } = self;
        let password = private_key_password.as_ref().map(|_| Redacted);
        f.debug_struct("TlsOptions")
            .field("trust_store", trust_store)
            .field("key_store", key_store)
            .field("private_key", private_key)
            .field("private_key_password", &password)
            .field("enabled_cipher_suites", enabled_cipher_suites)
            .field("enable_server_cert_auth", enable_server_cert_auth)
            .field("version", version)
            .field("verify", verify)
            .field("ca_path", ca_path)
            .field("disable_default_trust_store", disable_default_trust_store)
            .field("protos", protos)
            .finish()
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Builder
/////////////////////////////////////////////////////////////////////////////

/// A path a setter was given, or `None` for an empty one, which names no
/// file: v1.x took an empty value as not set, and still does.
fn non_empty_path(path: &Path) -> Option<PathBuf> {
    (!path.as_os_str().is_empty()).then(|| path.to_path_buf())
}

/// Builder to create TLS options.
///
/// Its `Debug` output is that of [`TlsOptions`], which leaves out the
/// private key password.
#[derive(Default, Clone, Debug)]
pub struct TlsOptionsBuilder(TlsOptions);

impl TlsOptionsBuilder {
    /// Creates a new builder with default options.
    ///
    /// The defaults verify the broker's certificate — see
    /// [`TlsOptions::default`]. A trust store is still worth setting: with
    /// none, verification uses the system root certificates.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the name of the file in PEM format containing the public
    /// digital certificates trusted by the client.
    ///
    /// Any certificate in it is trusted as an anchor: a root CA, an
    /// intermediate CA alone, or the server's own certificate. That includes
    /// a self-signed server certificate marked as a CA (`CA:TRUE`), as
    /// `openssl req -x509` makes by default, which is accepted only because
    /// it is here, or in [`ca_path`](Self::ca_path). Its name and dates are
    /// still checked.
    ///
    /// rustls refuses an X.509 version 1 certificate, one with no
    /// extensions, as some old brokers still have; OpenSSL accepts one as
    /// the server's certificate. Such a certificate has to be reissued to
    /// work with rustls.
    pub fn trust_store<P>(&mut self, trust_store: P) -> &mut Self
    where
        P: AsRef<Path>,
    {
        self.0.trust_store = non_empty_path(trust_store.as_ref());
        self
    }

    /// Set the name of the file in PEM format containing the public
    /// certificate chain of the client.
    ///
    /// The client's own certificate comes first, then any intermediate CA
    /// certificates between it and a root the server trusts, in order. All
    /// of them are sent, since a server that trusts only the root needs the
    /// intermediates to link the two (RFC 8446 §4.4.2). The root itself can
    /// be left out.
    ///
    /// It may also include the client's private key.
    pub fn key_store<P>(&mut self, key_store: P) -> &mut Self
    where
        P: AsRef<Path>,
    {
        self.0.key_store = non_empty_path(key_store.as_ref());
        self
    }

    /// If not included in the Key Store, this setting points to the file
    /// in PEM format containing the client's private key.
    ///
    /// It needs a [`key_store`](Self::key_store) holding the certificate it
    /// goes with; without one, `connect()` fails with
    /// [`Error::InvalidArgument`](crate::Error).
    pub fn private_key<P>(&mut self, private_key: P) -> &mut Self
    where
        P: AsRef<Path>,
    {
        self.0.private_key = non_empty_path(private_key.as_ref());
        self
    }

    /// The password to load the client's private key if it's encrypted.
    ///
    /// With rustls, decrypting the key takes the `encrypted-keys` build
    /// feature; without it an encrypted key makes `connect()` fail with an
    /// [`Error::Tls`](crate::Error) of kind
    /// [`Unsupported`](crate::TlsErrorKind::Unsupported), whether or not a
    /// password is set. The key must be encrypted PKCS#8
    /// (`-----BEGIN ENCRYPTED PRIVATE KEY-----`, PBES2 with AES-CBC or
    /// 3DES-CBC); the legacy OpenSSL encryption (`Proc-Type: 4,ENCRYPTED`)
    /// is `Unsupported` as well, and can be converted with
    /// `openssl pkcs8 -topk8 -v2 aes-256-cbc`. OpenSSL reads both, with no
    /// extra feature.
    ///
    /// With either backend, an encrypted key and no password fails the
    /// connect with an [`Error::Tls`](crate::Error) saying so: the client
    /// never asks for one on the terminal. A password set for a key that
    /// isn't encrypted is ignored, so the same options work with both.
    /// OpenSSL takes passwords of up to 1024 bytes.
    ///
    /// The password protects the key file, not the running process: once
    /// decrypted, the key is in the process's memory like any other client
    /// key, and is not wiped when the client is dropped.
    pub fn private_key_password<S>(&mut self, private_key_password: S) -> &mut Self
    where
        S: Into<String>,
    {
        // Wiped first: an assignment would free the old password as it is.
        zeroize::Zeroize::zeroize(&mut self.0.private_key_password);
        let password = private_key_password.into();
        self.0.private_key_password = (!password.is_empty()).then_some(password);
        self
    }

    /// The list of cipher suites that the client will present to the server
    /// during the TLS handshake.
    ///
    /// Left empty, the default, the backend's own defaults are offered:
    /// with rustls, every suite the crypto provider supports (fewer with
    /// `fips`); with OpenSSL, its default list, which the system's OpenSSL
    /// configuration may narrow. Neither offers a suite without encryption.
    ///
    /// The names are separated by `:`, `,`, or spaces, in any case. Both
    /// backends take the TLS 1.3 suites by their names in RFC 8446:
    /// `TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`, and
    /// `TLS_CHACHA20_POLY1305_SHA256`; OpenSSL also has
    /// `TLS_AES_128_CCM_SHA256` and `TLS_AES_128_CCM_8_SHA256`, which rustls
    /// doesn't. The TLS 1.2 names are each backend's own, so a list naming
    /// them works with only one:
    ///
    /// - **rustls**: its names, such as
    ///   `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`, and for TLS 1.3 also its
    ///   own, such as `TLS13_AES_256_GCM_SHA384`. A list with no TLS 1.3
    ///   suite turns TLS 1.3 off, and one with only TLS 1.3 suites, TLS 1.2.
    ///   The suites are offered in the crypto provider's order of
    ///   preference, whatever the order of the list.
    /// - **OpenSSL**: an OpenSSL cipher list for TLS 1.2 and earlier, such as
    ///   `ECDHE-ECDSA-AES128-GCM-SHA256` or `HIGH:!aNULL`, mixed with the TLS
    ///   1.3 names in one string. A list with only TLS 1.3 suites requires
    ///   TLS 1.3. A list with none leaves TLS 1.3 on with its default
    ///   suites.
    ///
    /// With either, a name the backend doesn't know is passed over if
    /// another one is good, and rustls logs a warning naming it; a list
    /// where none is fails the connect with an [`Error::Tls`](crate::Error)
    /// of kind `Config`. A NUL character fails it with
    /// [`Error::InvalidArgument`](crate::Error).
    pub fn enabled_cipher_suites<S>(&mut self, enabled_cipher_suites: S) -> &mut Self
    where
        S: Into<String>,
    {
        self.0.enabled_cipher_suites = enabled_cipher_suites.into();
        self
    }

    /// Enable or disable verification of the server certificate.
    ///
    /// On by default. See [`TlsOptions::enable_server_cert_auth`].
    pub fn enable_server_cert_auth(&mut self, on: bool) -> &mut Self {
        self.0.enable_server_cert_auth = on;
        self
    }

    /// The lowest TLS version to use; see [`TlsVersion`].
    pub fn version(&mut self, ver: TlsVersion) -> &mut Self {
        self.0.version = ver;
        self
    }

    /// The lowest TLS version to use.
    ///
    /// The v1.x name of [`version()`](Self::version).
    #[deprecated(since = "2.0.0", note = "renamed to `version`")]
    pub fn ssl_version(&mut self, ver: TlsVersion) -> &mut Self {
        self.version(ver)
    }

    /// Whether the broker's certificate must name the host connected to.
    ///
    /// See [`TlsOptions::verify`]; defaults to `true`, and turning it off
    /// keeps chain verification but drops the identity check.
    ///
    /// The name is looked for in the certificate's Subject Alternative
    /// Names. rustls ignores the Common Name, so a certificate that names
    /// the host only there, as some older brokers' do, is refused, as
    /// RFC 6125 §6.4.4 advises; OpenSSL falls back to the Common Name.
    /// Turning this off accepts such a certificate with either backend.
    pub fn verify(&mut self, on: bool) -> &mut Self {
        self.0.verify = on;
        self
    }

    /// If set, this points to a directory containing CA certificates
    /// in PEM format. Every certificate in each file is used, so a file may
    /// be a bundle; files that are not PEM are passed over, and each one
    /// that is passed over is logged at debug level.
    pub fn ca_path<P>(&mut self, ca_path: P) -> &mut Self
    where
        P: AsRef<Path>,
    {
        self.0.ca_path = non_empty_path(ca_path.as_ref());
        self
    }

    /// Sets the TLS error callback.
    ///
    /// See [`on_tls_error`](TlsOptions::on_tls_error) for when it is called.
    ///
    /// Available with a runtime feature (`tokio` or `smol`), the callback
    /// taking the client that failed to connect.
    #[cfg(any(feature = "tokio", feature = "smol"))]
    pub fn error_callback<F>(&mut self, cb: F) -> &mut Self
    where
        F: Fn(&AsyncClient, &TlsError) + Send + Sync + 'static,
    {
        self.0.on_tls_error = Some(Arc::new(cb));
        self
    }

    /// Don't load the default TLS CA certificates.
    ///
    /// Use this when the broker's certificate comes from a private CA given
    /// with [`trust_store`](Self::trust_store) or [`ca_path`](Self::ca_path),
    /// so that a certificate from any public CA is not accepted as well.
    ///
    /// The default certificates are the system's. On Linux and the BSDs,
    /// both TLS backends look first at the files named by the
    /// `SSL_CERT_FILE` and `SSL_CERT_DIR` environment variables and then in
    /// the places those systems usually keep them, such as `/etc/ssl/certs`,
    /// so a static binary finds them as a dynamically linked one does; a
    /// container with no CA certificates installed has none to find. On
    /// macOS and Windows, the rustls backend reads the operating system's
    /// certificate store.
    ///
    /// They are loaded only when the server's certificate is checked
    /// ([`enable_server_cert_auth`](Self::enable_server_cert_auth)). Any
    /// that can't be loaded are logged as warnings and passed over, so they
    /// fail no connect with a [`trust_store`](Self::trust_store) of its own.
    /// With rustls, a connect that checks the certificate and is left with
    /// no CA certificate at all fails with an [`Error::Tls`](crate::Error)
    /// of kind `Config`, "no trusted CA certificates", saying why.
    pub fn disable_default_trust_store(&mut self, disable: bool) -> &mut Self {
        self.0.disable_default_trust_store = disable;
        self
    }

    /// If set, only these protocols are used during negotiation.
    ///
    /// Each name must be 1 to 255 bytes, which is what the protocol can
    /// carry (RFC 7301); otherwise `connect()` fails with
    /// [`Error::InvalidArgument`](crate::Error).
    ///
    /// Like [`ConnectOptionsBuilder::server_uris`](crate::ConnectOptionsBuilder::server_uris),
    /// it takes a slice of anything that is `AsRef<str>`, so a `Vec<String>`
    /// works as well as `&["mqtt"]`.
    pub fn alpn_protos<T>(&mut self, protos: &[T]) -> &mut Self
    where
        T: AsRef<str>,
    {
        self.0.protos = protos.iter().map(|s| s.as_ref().to_string()).collect();
        self
    }

    /// Create the TLS options from the builder.
    pub fn finalize(&self) -> TlsOptions {
        self.0.clone()
    }

    /// Takes the TLS options out of the builder, leaving it in its default
    /// state.
    ///
    /// The options are those [`finalize`](Self::finalize) would return, but
    /// moved rather than copied. The builder can be used again, starting from
    /// the defaults.
    ///
    /// The defaults verify the broker's certificate, so a builder that had
    /// turned that off has it on again.
    pub fn take(&mut self) -> TlsOptions {
        std::mem::take(self).into()
    }
}

/// Takes the options a builder holds, the same as
/// [`TlsOptionsBuilder::finalize`] but without the copy.
impl From<TlsOptionsBuilder> for TlsOptions {
    fn from(builder: TlsOptionsBuilder) -> Self {
        builder.0
    }
}

/// Copies out the options a builder holds, the same as
/// [`TlsOptionsBuilder::finalize`].
///
/// The builder's setters return `&mut TlsOptionsBuilder`, so this is the
/// conversion a chain of them reaches.
impl From<&mut TlsOptionsBuilder> for TlsOptions {
    fn from(builder: &mut TlsOptionsBuilder) -> Self {
        builder.finalize()
    }
}

/// Lets a builder stand in for the optional options that
/// [`ConnectOptionsBuilder::tls_options`](crate::ConnectOptionsBuilder::tls_options)
/// takes, without `finalize()`.
///
/// `Into` does not chain, so the impl above does not reach
/// `Option<TlsOptions>` on its own.
impl From<TlsOptionsBuilder> for Option<TlsOptions> {
    fn from(builder: TlsOptionsBuilder) -> Self {
        Some(builder.0)
    }
}

/// Lets a chain of the builder's setters stand in for the optional options
/// that
/// [`ConnectOptionsBuilder::tls_options`](crate::ConnectOptionsBuilder::tls_options)
/// takes, without `finalize()`:
/// `.tls_options(TlsOptionsBuilder::new().trust_store("ca.crt"))`.
///
/// `Into` does not chain, so the impl above does not reach
/// `Option<TlsOptions>` on its own.
impl From<&mut TlsOptionsBuilder> for Option<TlsOptions> {
    fn from(builder: &mut TlsOptionsBuilder) -> Self {
        Some(builder.finalize())
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    /// A builder, or a chain of its setters, can be given wherever TLS
    /// options are taken, without `finalize()`, and converts to the same
    /// options.
    /// A file name or password set to an empty value names nothing, so
    /// `check` refuses it; `None` is how to leave one out. The setters turn
    /// an empty value into `None`, as v1.x took an empty one as not set.
    #[test]
    fn test_empty_values_are_none_and_refused() {
        use crate::Error;
        let opts = TlsOptionsBuilder::new()
            .trust_store("")
            .key_store("")
            .private_key("")
            .private_key_password("")
            .ca_path("")
            .finalize();
        assert_eq!(opts.trust_store, None);
        assert_eq!(opts.key_store, None);
        assert_eq!(opts.private_key, None);
        assert_eq!(opts.private_key_password, None);
        assert_eq!(opts.ca_path, None);
        assert!(opts.check().is_ok());

        let refused = |opts: TlsOptions, what: &str| matches!(opts.check(), Err(Error::InvalidArgument(m)) if m.contains(what));
        let empty = Some(PathBuf::new());
        for (name, set) in [
            (
                "trust_store",
                (|o: &mut TlsOptions, p| o.trust_store = p) as fn(&mut TlsOptions, Option<PathBuf>),
            ),
            ("key_store", |o, p| o.key_store = p),
            ("private_key", |o, p| o.private_key = p),
            ("ca_path", |o, p| o.ca_path = p),
        ] {
            let mut opts = TlsOptions::default();
            set(&mut opts, empty.clone());
            assert!(refused(opts, name), "{name}");
        }
        let mut opts = TlsOptions::new();
        opts.private_key_password = Some(String::new());
        assert!(refused(opts, "password"));
    }

    /// The path getters borrow the field: `None` for a path that isn't set,
    /// and the path for one that is.
    #[test]
    fn test_path_getters_borrow() {
        let opts = TlsOptions::default();
        assert_eq!(opts.trust_store(), None);
        assert_eq!(opts.key_store(), None);
        assert_eq!(opts.private_key(), None);
        assert_eq!(opts.ca_path(), None);

        let opts = TlsOptionsBuilder::new()
            .trust_store("/ca.crt")
            .key_store("/c.pem")
            .private_key("/k.pem")
            .ca_path("/certs")
            .finalize();
        assert_eq!(opts.trust_store(), Some(Path::new("/ca.crt")));
        assert_eq!(opts.key_store(), Some(Path::new("/c.pem")));
        assert_eq!(opts.private_key(), Some(Path::new("/k.pem")));
        assert_eq!(opts.ca_path(), Some(Path::new("/certs")));
    }

    /// ALPN names may be given as `&str` or `String`, as server URIs may.
    #[test]
    fn test_alpn_protos_takes_any_str() {
        let want = ["mqtt".to_string(), "x-amzn-mqtt-ca".to_string()];
        let strs = ["mqtt", "x-amzn-mqtt-ca"];
        let owned: Vec<String> = strs.iter().map(|s| s.to_string()).collect();

        for opts in [
            TlsOptionsBuilder::new().alpn_protos(&strs).finalize(),
            TlsOptionsBuilder::new().alpn_protos(&owned).finalize(),
            TlsOptionsBuilder::new().alpn_protos(&want).finalize(),
        ] {
            assert_eq!(opts.alpn_protos(), want);
        }
        let none = TlsOptionsBuilder::new()
            .alpn_protos(&[] as &[&str])
            .finalize();
        assert!(none.alpn_protos().is_empty());
    }

    #[test]
    fn test_builder_conversions() {
        use crate::ConnectOptionsBuilder;

        let tls = |o: &crate::ConnectOptions| o.tls.as_ref().unwrap().trust_store.clone();
        let opts = ConnectOptionsBuilder::new()
            .tls_options(TlsOptionsBuilder::new().trust_store("ca.crt"))
            .finalize();
        assert_eq!(tls(&opts), Some(PathBuf::from("ca.crt")));

        let mut bld = TlsOptionsBuilder::new();
        bld.trust_store("ca.crt").alpn_protos(&["mqtt"]);
        let opts = ConnectOptionsBuilder::new()
            .tls_options(bld.clone())
            .finalize();
        assert_eq!(tls(&opts), Some(PathBuf::from("ca.crt")));

        let owned: TlsOptions = bld.clone().into();
        let copied: TlsOptions = (&mut bld).into();
        assert_eq!(owned.trust_store(), copied.trust_store());
        assert_eq!(owned.alpn_protos(), copied.alpn_protos());
    }

    /// The builder's `Debug` is the options', with the password redacted.
    #[test]
    fn test_builder_debug_redacts_password() {
        let bld = TlsOptionsBuilder::new()
            .private_key_password("s3cret")
            .clone();
        let dbg = format!("{bld:?}");
        assert!(dbg.starts_with("TlsOptionsBuilder(TlsOptions {"), "{dbg}");
        assert!(!dbg.contains("s3cret"), "{dbg}");
    }

    /// Options that cannot work are refused when connecting: a private key
    /// without the certificate it goes with, which both backends would
    /// otherwise ignore, ALPN names the wire format cannot carry, and a NUL
    /// in the cipher suite list, which OpenSSL takes as a C string.
    #[test]
    fn test_check() {
        assert!(TlsOptions::default().check().is_ok());

        let opts = TlsOptionsBuilder::new().private_key("key.pem").finalize();
        assert!(
            matches!(opts.check(), Err(crate::Error::InvalidArgument(m)) if m.contains("key store"))
        );
        let opts = TlsOptionsBuilder::new()
            .key_store("cert.pem")
            .private_key("key.pem")
            .finalize();
        assert!(opts.check().is_ok());

        let long = "x".repeat(256);
        for bad in [&["mqtt", ""][..], &[long.as_str()][..]] {
            let opts = TlsOptionsBuilder::new().alpn_protos(bad).finalize();
            assert!(
                matches!(opts.check(), Err(crate::Error::InvalidArgument(m)) if m.contains("ALPN"))
            );
        }
        let max = "x".repeat(255);
        let opts = TlsOptionsBuilder::new()
            .alpn_protos(&["mqtt", &max])
            .finalize();
        assert!(opts.check().is_ok());

        let opts = TlsOptionsBuilder::new()
            .enabled_cipher_suites("HIGH\0:!aNULL")
            .finalize();
        assert!(matches!(opts.check(), Err(crate::Error::InvalidArgument(m)) if m.contains("NUL")));
        let opts = TlsOptionsBuilder::new()
            .enabled_cipher_suites("HIGH:!aNULL")
            .finalize();
        assert!(opts.check().is_ok());

        // `ConnectOptions::check`, which `connect()` runs, applies it.
        let opts = crate::ConnectOptionsBuilder::new()
            .tls_options(TlsOptionsBuilder::new().private_key("key.pem").finalize())
            .finalize();
        assert!(matches!(
            opts.check(),
            Err(crate::Error::InvalidArgument(_))
        ));
    }

    /// Verification is on unless the application turns it off. A derived
    /// `Default` made both switches `false`, which silently accepted any
    /// certificate from any issuer.
    #[test]
    fn test_default_verifies_the_server() {
        let opts = TlsOptions::default();
        assert!(opts.enable_server_cert_auth);
        assert!(opts.verify);
    }

    /// The three ways of asking for default options agree.
    #[test]
    fn test_new_and_builder_match_the_default() {
        for opts in [
            TlsOptions::new(),
            TlsOptionsBuilder::new().finalize(),
            TlsOptionsBuilder::default().finalize(),
        ] {
            assert!(opts.enable_server_cert_auth);
            assert!(opts.verify);
        }
    }

    /// Setting a trust store must not weaken anything: the certificate is
    /// still checked against it, and must still name the host.
    #[test]
    fn test_trust_store_leaves_verification_on() {
        let opts = TlsOptionsBuilder::new().trust_store("/ca.crt").finalize();
        assert!(opts.enable_server_cert_auth);
        assert!(opts.verify);
        assert_eq!(opts.trust_store, Some(PathBuf::from("/ca.crt")));
    }

    /// The two switches are independent: waiving the name check keeps the
    /// chain check, and vice versa.
    #[test]
    fn test_the_two_switches_are_independent() {
        let opts = TlsOptionsBuilder::new().verify(false).finalize();
        assert!(opts.enable_server_cert_auth, "chain check stays on");
        assert!(!opts.verify);

        let opts = TlsOptionsBuilder::new()
            .enable_server_cert_auth(false)
            .finalize();
        assert!(!opts.enable_server_cert_auth);
        assert!(opts.verify, "the name switch is untouched");
    }

    /// The remaining fields are still empty by default, so turning
    /// verification on did not quietly set anything else.
    #[test]
    fn test_default_leaves_every_other_field_empty() {
        let opts = TlsOptions::default();
        assert_eq!(opts.trust_store, None);
        assert_eq!(opts.key_store, None);
        assert_eq!(opts.private_key, None);
        assert!(opts.private_key_password.is_none());
        assert!(opts.enabled_cipher_suites.is_empty());
        assert_eq!(opts.version, TlsVersion::Default);
        assert_eq!(opts.ca_path, None);
        #[cfg(any(feature = "tokio", feature = "smol"))]
        assert!(opts.on_tls_error.is_none());
        assert!(!opts.disable_default_trust_store);
        assert!(opts.protos.is_empty());
    }

    /// Options round-trip, and the callback field is left behind because a
    /// callback is code rather than configuration.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_round_trip() {
        let mut builder = TlsOptionsBuilder::new();
        builder
            .trust_store("/ca.crt")
            .key_store("/client.pem")
            .enable_server_cert_auth(true)
            .verify(false)
            .alpn_protos(&["mqtt"]);
        #[cfg(any(feature = "tokio", feature = "smol"))]
        builder.error_callback(|_, _| {});
        let opts = builder.finalize();
        #[cfg(any(feature = "tokio", feature = "smol"))]
        assert!(opts.on_tls_error.is_some());

        let back: TlsOptions =
            serde_json::from_str(&serde_json::to_string(&opts).unwrap()).unwrap();
        assert_eq!(back.trust_store, Some(PathBuf::from("/ca.crt")));
        assert_eq!(back.key_store, Some(PathBuf::from("/client.pem")));
        assert!(back.enable_server_cert_auth);
        assert!(!back.verify);
        assert_eq!(back.protos, vec!["mqtt".to_string()]);
        #[cfg(any(feature = "tokio", feature = "smol"))]
        assert!(
            back.on_tls_error.is_none(),
            "a callback cannot be read back"
        );
    }

    /// A configuration file that names only a trust store still verifies:
    /// the fields it leaves out come from the secure `Default`.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_partial_input_keeps_verification_on() {
        let opts: TlsOptions = serde_json::from_str(r#"{"trust_store":"/ca.crt"}"#).unwrap();
        assert_eq!(opts.trust_store, Some(PathBuf::from("/ca.crt")));
        assert!(opts.enable_server_cert_auth);
        assert!(opts.verify);

        let empty: TlsOptions = serde_json::from_str("{}").unwrap();
        assert!(empty.enable_server_cert_auth);
        assert!(empty.verify);
    }

    // The v1.x accessors, kept with the fields public. They borrow, where
    // v1.x's returned owned values.
    #[test]
    fn test_accessors() {
        let opts = TlsOptionsBuilder::new()
            .trust_store("ca.pem")
            .key_store("client.pem")
            .private_key("client.key")
            .ca_path("/etc/ssl/certs")
            .enabled_cipher_suites("TLS13_AES_128_GCM_SHA256")
            .enable_server_cert_auth(false)
            .disable_default_trust_store(true)
            .alpn_protos(&["mqtt", "x-amzn-mqtt-ca"])
            .finalize();

        assert_eq!(Some(Path::new("ca.pem")), opts.trust_store());
        assert_eq!(Some(Path::new("client.pem")), opts.key_store());
        assert_eq!(Some(Path::new("client.key")), opts.private_key());
        assert_eq!(Some(Path::new("/etc/ssl/certs")), opts.ca_path());
        assert_eq!("TLS13_AES_128_GCM_SHA256", opts.enabled_cipher_suites());
        assert!(!opts.enable_server_cert_auth());
        assert!(opts.is_default_trust_store_disabled());
        assert_eq!(["mqtt", "x-amzn-mqtt-ca"], opts.alpn_protos());
    }

    /// `take` moves the options out and leaves the builder at its defaults,
    /// which verify the broker.
    #[test]
    fn test_take() {
        let mut bld = TlsOptionsBuilder::new();
        bld.trust_store("ca.pem")
            .private_key_password("secret")
            .enable_server_cert_auth(false)
            .verify(false);

        let opts = bld.take();
        assert_eq!(Some(Path::new("ca.pem")), opts.trust_store());
        assert_eq!(Some("secret"), opts.private_key_password.as_deref());
        assert!(!opts.enable_server_cert_auth);
        assert!(!opts.verify);

        let opts = bld.take();
        assert_eq!(None, opts.trust_store());
        assert_eq!(None, opts.private_key_password);
        assert!(opts.enable_server_cert_auth);
        assert!(opts.verify);
    }
}
