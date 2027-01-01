// tests/common/mod.rs
//
// A scripted MQTT broker for the Eclipse Paho MQTT Rust client tests.
//
// Some protocol behaviour cannot be provoked from a stock Mosquitto: it will
// not refuse a subscription that its configuration allows, will not impose a
// Server Keep Alive, and has no enhanced-authentication method built in.
// These tests instead drive the client against a broker scripted for the
// case at hand, built on `paho-mqtt-codec` — which also exercises the codec
// from the server's side.

#![allow(dead_code)] // each test file uses a different part of this

use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
    thread::JoinHandle,
    time::Duration,
};

use bytes::BytesMut;
use paho_mqtt::{
    MqttVersion,
    paho_mqtt_codec::{Packet, RawPacket},
};

/// What a handler wants done in response to one packet.
pub struct Reply {
    /// Packets to send back, in order.
    pub packets: Vec<Packet>,
    /// Drop the connection once they have gone out — how a test provokes a
    /// reconnect.
    pub close: bool,
}

impl Reply {
    /// Send nothing and keep the connection.
    pub fn none() -> Self {
        Self {
            packets: Vec::new(),
            close: false,
        }
    }

    /// Send these packets, then drop the connection.
    pub fn close_after(packets: Vec<Packet>) -> Self {
        Self {
            packets,
            close: true,
        }
    }
}

impl From<Vec<Packet>> for Reply {
    fn from(packets: Vec<Packet>) -> Self {
        Self {
            packets,
            close: false,
        }
    }
}

/// A persistence store the test can look inside.
///
/// Every clone shares one map, so a test can watch what the client writes
/// while the client owns its own handle to the same store.
#[derive(Clone, Default)]
pub struct SpyPersistence(Arc<Mutex<std::collections::HashMap<String, Vec<u8>>>>);

impl SpyPersistence {
    pub fn new() -> Self {
        Self::default()
    }

    /// The keys currently held, sorted.
    pub fn keys(&self) -> Vec<String> {
        let mut k: Vec<_> = self.0.lock().unwrap().keys().cloned().collect();
        k.sort();
        k
    }

    /// Decodes the packet stored under `key`, for the given version.
    pub fn packet(&self, key: &str, ver: MqttVersion) -> Option<Packet> {
        let data = self.0.lock().unwrap().get(key).cloned()?;
        let mut buf = BytesMut::from(data.as_slice());
        let raw = RawPacket::decode(&mut buf).ok()??;
        Packet::from_raw(raw, ver).ok()
    }

    /// Writes an entry directly, to set up a store as a previous run of the
    /// program would have left it.
    pub fn preload(&self, key: &str, packet: &Packet, ver: MqttVersion) {
        let mut buf = BytesMut::new();
        packet.encode(&mut buf, ver).unwrap();
        self.0.lock().unwrap().insert(key.to_string(), buf.to_vec());
    }
}

impl paho_mqtt::ClientPersistence for SpyPersistence {
    fn open(&mut self, _client_id: &str, _server_uri: &str) -> paho_mqtt::Result<()> {
        Ok(())
    }
    fn close(&mut self) -> paho_mqtt::Result<()> {
        Ok(())
    }
    fn put(&mut self, key: &str, buffers: Vec<&[u8]>) -> paho_mqtt::Result<()> {
        self.0
            .lock()
            .unwrap()
            .insert(key.to_string(), buffers.concat());
        Ok(())
    }
    fn get(&mut self, key: &str) -> paho_mqtt::Result<Vec<u8>> {
        self.0
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| paho_mqtt::Error::Persistence(format!("key not found: {key}")))
    }
    fn remove(&mut self, key: &str) -> paho_mqtt::Result<()> {
        self.0.lock().unwrap().remove(key);
        Ok(())
    }
    fn keys(&mut self) -> paho_mqtt::Result<Vec<String>> {
        Ok(self.0.lock().unwrap().keys().cloned().collect())
    }
    fn clear(&mut self) -> paho_mqtt::Result<()> {
        self.0.lock().unwrap().clear();
        Ok(())
    }
    fn contains_key(&mut self, key: &str) -> bool {
        self.0.lock().unwrap().contains_key(key)
    }
}

/// A broker that serves one or more connections from a handler closure.
pub struct ScriptedBroker {
    /// URI to hand to `AsyncClient::new`.
    pub uri: String,
    received: Arc<Mutex<Vec<Packet>>>,
    ending: Arc<Mutex<Option<Ending>>>,
    negotiated: Arc<Mutex<Option<Negotiated>>>,
    handle: Option<JoinHandle<()>>,
}

/// The TLS version and cipher suite a TLS test broker negotiated.
pub type Negotiated = (rustls::ProtocolVersion, rustls::CipherSuite);

/// What the broker read after a client's DISCONNECT, which tells how the
/// client closed the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending {
    /// A clean end of stream: a FIN on TCP, a `close_notify` before it on
    /// TLS.
    Eof,
    /// A WebSocket Close frame, then a clean end of stream: on TLS, with a
    /// `close_notify`.
    CloseFrame,
    /// More data, which nothing should send after a DISCONNECT.
    Data,
    /// A read error: on TLS, a connection that ended without a
    /// `close_notify`.
    Error(String),
}

impl ScriptedBroker {
    /// Every packet the broker has decoded so far, in arrival order.
    pub fn received(&self) -> Vec<Packet> {
        self.received.lock().unwrap().clone()
    }

    /// The packets of one type received so far.
    pub fn received_matching<T>(&self, f: impl Fn(&Packet) -> Option<T>) -> Vec<T> {
        self.received().iter().filter_map(f).collect()
    }

    /// Waits until `pred` holds over the received packets, or the timeout
    /// expires. Returns whether it held.
    pub fn wait_until(&self, timeout: Duration, pred: impl Fn(&[Packet]) -> bool) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if pred(&self.received()) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        pred(&self.received())
    }

    /// Waits for the broker thread to finish serving its connection.
    pub fn join(mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }

    /// The TLS version and cipher suite negotiated with the client, once a
    /// TLS broker's handshake has finished.
    pub fn negotiated(&self) -> Option<Negotiated> {
        *self.negotiated.lock().unwrap()
    }

    /// Waits for the broker thread to finish, and returns what it read
    /// after the client's DISCONNECT on the last connection that sent one.
    pub fn join_ending(self) -> Option<Ending> {
        let ending = Arc::clone(&self.ending);
        self.join();
        ending.lock().unwrap().clone()
    }
}

/// Starts a broker that answers each packet with whatever `handler` returns.
///
/// The handler sees every decoded packet, including CONNECT, so each test
/// decides its own CONNACK — that is how the negotiated properties (Receive
/// Maximum, Server Keep Alive, Assigned Client Identifier, Topic Alias
/// Maximum) get under test. Returning packets sends them in order.
///
/// The connection is served until the client disconnects or closes it.
pub fn spawn_broker<F>(mut handler: F) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    spawn_broker_seq(1, move |pkt, _| Reply::from(handler(pkt)))
}

/// Starts a broker that serves up to `max_conns` connections in turn.
///
/// The handler additionally receives the zero-based number of the connection
/// the packet arrived on, so a test can answer the first connection
/// differently from the reconnect that follows it — which is how session
/// resumption gets under test.
pub fn spawn_broker_seq<F>(max_conns: usize, mut handler: F) -> ScriptedBroker
where
    F: FnMut(&Packet, usize) -> Reply + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("tcp://{}", listener.local_addr().unwrap());
    let received = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&received);
    let ending = Arc::new(Mutex::new(None));
    let ended = Arc::clone(&ending);
    let negotiated = Arc::default();

    let handle = std::thread::spawn(move || {
        for conn in 0..max_conns {
            let Ok((sock, _)) = listener.accept() else {
                return;
            };
            sock.set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            serve_connection(sock, conn, &recorded, &ended, &mut handler);
        }
    });

    ScriptedBroker {
        uri,
        received,
        ending,
        negotiated,
        handle: Some(handle),
    }
}

/// Serves one connection: decode packets, record them, and send whatever the
/// handler asks for. Generic over the stream so the same loop serves a plain
/// TCP connection and a TLS one.
///
/// After a DISCONNECT it makes one more read, and records in `ended` what
/// that found, which tells how the client closed the connection.
fn serve_connection<S, F>(
    mut sock: S,
    conn: usize,
    recorded: &Arc<Mutex<Vec<Packet>>>,
    ended: &Mutex<Option<Ending>>,
    handler: &mut F,
) where
    S: Read + Write,
    F: FnMut(&Packet, usize) -> Reply,
{
    let mut buf = BytesMut::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    // Until CONNECT names a version, decode as v5; CONNECT is
    // self-describing, so this only has to be a placeholder.
    let mut ver = MqttVersion::V5;

    loop {
        let n = match sock.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        buf.extend_from_slice(&tmp[..n]);

        while let Some(raw) = match RawPacket::decode(&mut buf) {
            Ok(r) => r,
            Err(_) => return,
        } {
            let Ok(packet) = Packet::from_raw(raw, ver) else {
                return;
            };
            if let Packet::Connect(c) = &packet {
                ver = c.version;
            }
            let is_disconnect = matches!(packet, Packet::Disconnect(_));
            recorded.lock().unwrap().push(packet.clone());

            let reply = handler(&packet, conn);
            for pkt in reply.packets {
                let mut out = BytesMut::new();
                if pkt.encode(&mut out, ver).is_err() || sock.write_all(&out).is_err() {
                    return;
                }
            }
            if is_disconnect {
                let ending = match sock.read(&mut tmp) {
                    Ok(0) => Ending::Eof,
                    Ok(_) => Ending::Data,
                    Err(e) => Ending::Error(e.to_string()),
                };
                *ended.lock().unwrap() = Some(ending);
                return;
            }
            if reply.close {
                return;
            }
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
// TLS
/////////////////////////////////////////////////////////////////////////////

/// A throw-away certificate authority and a server certificate it signed.
///
/// Lets a test connect to `127.0.0.1` while the broker presents a
/// certificate naming something else, which is the only way to tell whether
/// host-name verification is actually being done.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub struct TestCerts {
    /// PEM file holding the CA certificate, for `TlsOptions::trust_store`.
    pub ca_file: tempfile::TempPath,
    /// PEM file holding the intermediate CA certificate, which the CA
    /// signed.
    pub intermediate_file: tempfile::TempPath,
    /// PEM file holding a client certificate signed by the same CA, for
    /// `TlsOptions::key_store`.
    pub client_cert_file: tempfile::TempPath,
    /// PEM file holding that certificate's private key, for
    /// `TlsOptions::private_key`.
    pub client_key_file: tempfile::TempPath,
    /// That private key as PKCS#8 DER, for tests that store it another way
    /// (encrypted, say).
    pub client_key_der: Vec<u8>,
    /// PEM file holding a client certificate signed by an intermediate CA,
    /// followed by the intermediate, which the CA signed: a chain the
    /// server can check only if the client sends all of it.
    pub client_chain_file: tempfile::TempPath,
    /// PEM file holding the private key of the first certificate in
    /// `client_chain_file`.
    pub client_chain_key_file: tempfile::TempPath,
    ca_der: Vec<u8>,
    cert_der: Vec<u8>,
    key_der: Vec<u8>,
}

#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
impl TestCerts {
    /// Creates a CA and a server certificate valid for `server_name` only.
    pub fn new(server_name: &str) -> Self {
        Self::with_server_params(server_name, |_| {})
    }

    /// As [`new`](Self::new), with a server certificate that has expired.
    pub fn expired(server_name: &str) -> Self {
        Self::with_server_params(server_name, |params| {
            params.not_before = rcgen::date_time_ymd(2000, 1, 1);
            params.not_after = rcgen::date_time_ymd(2001, 1, 1);
        })
    }

    /// As [`new`](Self::new), with a server certificate whose extended key
    /// usage allows client authentication only, not use by a server.
    pub fn wrong_purpose(server_name: &str) -> Self {
        Self::with_server_params(server_name, |params| {
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        })
    }

    /// As [`new`](Self::new), with the server certificate signed by the
    /// intermediate CA rather than by the CA itself. The broker sends it
    /// alone, without the intermediate.
    pub fn from_intermediate(server_name: &str) -> Self {
        Self::build(server_name, true, |_| {})
    }

    /// As [`new`](Self::new), with a server certificate that is not valid yet.
    pub fn not_yet_valid(server_name: &str) -> Self {
        Self::with_server_params(server_name, |params| {
            params.not_before = rcgen::date_time_ymd(2900, 1, 1);
        })
    }

    fn with_server_params(
        server_name: &str,
        adjust: impl FnOnce(&mut rcgen::CertificateParams),
    ) -> Self {
        Self::build(server_name, false, adjust)
    }

    /// The certificates; with `from_intermediate`, the server's is signed by
    /// the intermediate CA rather than by the CA itself.
    fn build(
        server_name: &str,
        from_intermediate: bool,
        adjust: impl FnOnce(&mut rcgen::CertificateParams),
    ) -> Self {
        use rcgen::{
            BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
        };
        use std::io::Write as _;

        let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "paho-rust-v2 test CA");
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.clone().self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);

        // An intermediate CA, which the CA signed.
        let mut int_params = CertificateParams::new(Vec::new()).unwrap();
        int_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        int_params
            .distinguished_name
            .push(DnType::CommonName, "paho-rust-v2 test intermediate CA");
        int_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let int_key = KeyPair::generate().unwrap();
        let int_cert = int_params.clone().signed_by(&int_key, &issuer).unwrap();
        let int_issuer = Issuer::new(int_params, int_key);

        let mut params = CertificateParams::new(vec![server_name.to_string()]).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, server_name);
        adjust(&mut params);
        let key = KeyPair::generate().unwrap();
        let server_issuer = if from_intermediate {
            &int_issuer
        } else {
            &issuer
        };
        let cert = params.signed_by(&key, server_issuer).unwrap();

        // A client certificate from the same CA, for mutual TLS.
        let mut client_params = CertificateParams::new(Vec::new()).unwrap();
        client_params
            .distinguished_name
            .push(DnType::CommonName, "paho-rust-v2 test client");
        let client_key = KeyPair::generate().unwrap();
        let client_cert = client_params
            .clone()
            .signed_by(&client_key, &issuer)
            .unwrap();

        // A client certificate the intermediate signed.
        let chain_key = KeyPair::generate().unwrap();
        let chain_cert = client_params.signed_by(&chain_key, &int_issuer).unwrap();

        let write = |contents: String| {
            let mut f = tempfile::NamedTempFile::new().unwrap();
            f.write_all(contents.as_bytes()).unwrap();
            f.flush().unwrap();
            f.into_temp_path()
        };

        Self {
            ca_file: write(ca_cert.pem()),
            intermediate_file: write(int_cert.pem()),
            client_cert_file: write(client_cert.pem()),
            client_key_file: write(client_key.serialize_pem()),
            client_key_der: client_key.serialize_der(),
            client_chain_file: write(chain_cert.pem() + &int_cert.pem()),
            client_chain_key_file: write(chain_key.serialize_pem()),
            ca_der: ca_cert.der().to_vec(),
            cert_der: cert.der().to_vec(),
            key_der: key.serialize_der(),
        }
    }

    /// As [`new`](Self::new), with the server presenting a self-signed
    /// certificate marked as a CA (`CA:TRUE`), as `openssl req -x509` makes
    /// by default, in place of one the CA signed. `ca_file` holds that
    /// certificate, so trusting it trusts the server directly. Two sets made
    /// with the same name have certificates with the same subject.
    pub fn self_signed_ca(
        server_name: &str,
        adjust: impl FnOnce(&mut rcgen::CertificateParams),
    ) -> Self {
        use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
        use std::io::Write as _;

        let mut params = CertificateParams::new(vec![server_name.to_string()]).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, server_name);
        adjust(&mut params);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();

        let mut ca_file = tempfile::NamedTempFile::new().unwrap();
        ca_file.write_all(cert.pem().as_bytes()).unwrap();
        ca_file.flush().unwrap();

        Self {
            ca_file: ca_file.into_temp_path(),
            cert_der: cert.der().to_vec(),
            key_der: key.serialize_der(),
            ..Self::new(server_name)
        }
    }

    /// The CA file path, for `TlsOptionsBuilder::trust_store`.
    pub fn ca_path(&self) -> &std::path::Path {
        &self.ca_file
    }
}

/// The provider for the test brokers: ring, whatever provider the client
/// under test was built with, so the servers do not change with it.
///
/// rustls deprecated `ring::default_provider()` because ring has no
/// post-quantum key exchange; that does not matter to a local test server,
/// and there is no replacement.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Starts a TLS broker that additionally *requires* a client certificate
/// signed by the test CA, for exercising mutual TLS.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub fn spawn_mtls_broker<F>(certs: &TestCerts, handler: F) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    spawn_mtls_broker_versions(certs, rustls::DEFAULT_VERSIONS, handler)
}

/// As [`spawn_mtls_broker`], speaking only the TLS `versions` given:
/// `&[&rustls::version::TLS12]` for a broker that refuses a client without
/// a certificate during the handshake, rather than after it as in TLS 1.3.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub fn spawn_mtls_broker_versions<F>(
    certs: &TestCerts,
    versions: &[&'static rustls::SupportedProtocolVersion],
    handler: F,
) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    use rustls::pki_types::CertificateDer;

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from(certs.ca_der.clone()))
        .unwrap();
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        ring_provider(),
    )
    .build()
    .unwrap();
    spawn_tls_broker_with("127.0.0.1:0", certs, versions, Some(verifier), handler)
}

/// Starts a TLS broker presenting `certs`, answering from `handler`.
///
/// The returned URI uses `127.0.0.1`, which the certificate does not name —
/// so whether the handshake succeeds is exactly the question of whether the
/// client checked the name.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub fn spawn_tls_broker<F>(certs: &TestCerts, handler: F) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    spawn_tls_broker_with(
        "127.0.0.1:0",
        certs,
        rustls::DEFAULT_VERSIONS,
        None,
        handler,
    )
}

/// As [`spawn_tls_broker`], speaking only the TLS `versions` given.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub fn spawn_tls_broker_versions<F>(
    certs: &TestCerts,
    versions: &[&'static rustls::SupportedProtocolVersion],
    handler: F,
) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    spawn_tls_broker_with("127.0.0.1:0", certs, versions, None, handler)
}

/// As [`spawn_tls_broker`], listening on `bind`; `"[::1]:0"` gives a URI
/// with an IPv6 literal, `tls://[::1]:port`.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
pub fn spawn_tls_broker_on<F>(bind: &str, certs: &TestCerts, handler: F) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    spawn_tls_broker_with(bind, certs, rustls::DEFAULT_VERSIONS, None, handler)
}

/// Shared body of [`spawn_tls_broker`] and [`spawn_mtls_broker`]; `verifier`
/// is `Some` when a client certificate is required.
#[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
fn spawn_tls_broker_with<F>(
    bind: &str,
    certs: &TestCerts,
    versions: &[&'static rustls::SupportedProtocolVersion],
    verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
    mut handler: F,
) -> ScriptedBroker
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

    let listener = TcpListener::bind(bind).unwrap();
    let uri = format!("tls://{}", listener.local_addr().unwrap());
    let received = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&received);
    let ending = Arc::new(Mutex::new(None));
    let ended = Arc::clone(&ending);
    let negotiated = Arc::new(Mutex::new(None));
    let recorded_tls = Arc::clone(&negotiated);

    let builder = rustls::ServerConfig::builder_with_provider(ring_provider())
        .with_protocol_versions(versions)
        .unwrap();
    let cfg = match verifier {
        Some(v) => builder.with_client_cert_verifier(v),
        None => builder.with_no_client_auth(),
    }
    .with_single_cert(
        vec![CertificateDer::from(certs.cert_der.clone())],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(certs.key_der.clone())),
    )
    .unwrap();
    let cfg = Arc::new(cfg);

    let handle = std::thread::spawn(move || {
        let Ok((sock, _)) = listener.accept() else {
            return;
        };
        sock.set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let Ok(conn) = rustls::ServerConnection::new(cfg) else {
            return;
        };
        let mut tls = rustls::StreamOwned::new(conn, sock);
        // The handshake is finished first, so that what it negotiated can be
        // recorded. A refusal still sends its alert.
        while tls.conn.is_handshaking() {
            if tls.conn.complete_io(&mut tls.sock).is_err() {
                return;
            }
        }
        *recorded_tls.lock().unwrap() = tls
            .conn
            .protocol_version()
            .zip(tls.conn.negotiated_cipher_suite().map(|s| s.suite()));
        let mut h = move |p: &Packet, _: usize| Reply::from(handler(p));
        serve_connection(tls, 0, &recorded, &ended, &mut h);
    });

    ScriptedBroker {
        uri,
        received,
        ending,
        negotiated,
        handle: Some(handle),
    }
}

/////////////////////////////////////////////////////////////////////////////
// HTTP proxy
/////////////////////////////////////////////////////////////////////////////

/// A fake HTTP proxy, for testing `CONNECT` tunnelling.
pub struct TestProxy {
    /// URI to give to `ConnectOptionsBuilder::http_proxy`.
    pub uri: String,
    /// The `CONNECT` request lines the proxy received.
    requests: Arc<Mutex<Vec<String>>>,
}

impl TestProxy {
    /// The `CONNECT` requests seen so far.
    pub fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }
}

/// Reads a `CONNECT` request up to the blank line that ends its headers.
fn read_proxy_request(client: &mut std::net::TcpStream) -> Option<String> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match client.read(&mut byte) {
            Ok(1) => head.push(byte[0]),
            _ => return None,
        }
    }
    Some(String::from_utf8_lossy(&head).to_string())
}

/// Starts a proxy that answers one `CONNECT` with exactly `reply`, in a single
/// write, then closes the connection.
pub fn spawn_raw_proxy(reply: &'static [u8]) -> TestProxy {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);

    std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        if let Some(head) = read_proxy_request(&mut client) {
            seen.lock().unwrap().push(head);
            let _ = client.write_all(reply);
        }
    });

    TestProxy { uri, requests }
}

/// Starts a proxy that answers `CONNECT` with `status`, and — for a 2xx
/// status — then pipes bytes to and from `target` so the tunnel really works.
///
/// `status` is the whole status line, e.g. `"200 Connection established"` or
/// `"407 Proxy Authentication Required"`.
pub fn spawn_proxy(status: &'static str, target: Option<String>) -> TestProxy {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);

    std::thread::spawn(move || {
        while let Ok((mut client, _)) = listener.accept() {
            let seen = Arc::clone(&seen);
            let target = target.clone();
            std::thread::spawn(move || {
                let Some(head) = read_proxy_request(&mut client) else {
                    return;
                };
                seen.lock().unwrap().push(head);

                let resp = format!("HTTP/1.1 {status}\r\n\r\n");
                if client.write_all(resp.as_bytes()).is_err() {
                    return;
                }
                if !status.starts_with('2') {
                    return;
                }

                // Tunnel: copy in both directions, passing on each end's
                // close of its sending side as a real proxy does. Dropping
                // a cloned socket would not close it, so the other end
                // would wait on it.
                let Some(target) = target else { return };
                let Ok(upstream) = std::net::TcpStream::connect(&target) else {
                    return;
                };
                let (mut c_rd, mut c_wr) = (client.try_clone().unwrap(), client);
                let (mut u_rd, mut u_wr) = (upstream.try_clone().unwrap(), upstream);
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut c_rd, &mut u_wr);
                    let _ = u_wr.shutdown(std::net::Shutdown::Write);
                });
                let _ = std::io::copy(&mut u_rd, &mut c_wr);
                let _ = c_wr.shutdown(std::net::Shutdown::Write);
            });
        }
    });

    TestProxy { uri, requests }
}

/// How a WebSocket broker sends a reply.
#[cfg(any(feature = "websocket", feature = "smol-websocket"))]
pub enum WsReply {
    /// In one binary frame, as MQTT requires.
    Binary(Packet),
    /// In one text frame, which MQTT doesn't allow (MQTT-6.0.0-1). The
    /// encoded packet must be valid UTF-8.
    Text(Packet),
    /// As one message, in binary frames of at most this many bytes.
    Fragmented(Packet, usize),
}

/// Starts a `ws://` broker: a WebSocket upgrade, then MQTT in binary
/// frames.
#[cfg(any(feature = "websocket", feature = "smol-websocket"))]
pub fn spawn_ws_broker<F>(mut handler: F) -> (ScriptedBroker, String)
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    spawn_ws_broker_framed(move |pkt| handler(pkt).into_iter().map(WsReply::Binary).collect())
}

/// As [`spawn_ws_broker`], with the handler choosing how each reply is
/// framed.
#[cfg(any(feature = "websocket", feature = "smol-websocket"))]
pub fn spawn_ws_broker_framed<F>(handler: F) -> (ScriptedBroker, String)
where
    F: FnMut(&Packet) -> Vec<WsReply> + Send + 'static,
{
    spawn_ws_broker_over("ws", handler, Ok)
}

/// Starts a `wss://` broker: TLS, then a WebSocket upgrade, then MQTT in
/// binary frames — the whole stack a `wss://` URI implies.
#[cfg(any(
    all(feature = "tls", feature = "websocket"),
    all(feature = "openssl", feature = "websocket"),
    all(feature = "smol-tls", feature = "smol-websocket")
))]
pub fn spawn_wss_broker<F>(certs: &TestCerts, mut handler: F) -> (ScriptedBroker, String)
where
    F: FnMut(&Packet) -> Vec<Packet> + Send + 'static,
{
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

    let cfg = Arc::new(
        rustls::ServerConfig::builder_with_provider(ring_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(certs.cert_der.clone())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(certs.key_der.clone())),
            )
            .unwrap(),
    );
    let handler = move |pkt: &Packet| handler(pkt).into_iter().map(WsReply::Binary).collect();
    spawn_ws_broker_over("wss", handler, move |sock| {
        let conn = rustls::ServerConnection::new(cfg).map_err(|_| ())?;
        Ok(rustls::StreamOwned::new(conn, sock))
    })
}

/// Starts a WebSocket broker under `scheme`, on the stream `wrap` makes of
/// the accepted socket (TLS, or the socket itself).
#[cfg(any(feature = "websocket", feature = "smol-websocket"))]
fn spawn_ws_broker_over<F, S, W>(scheme: &str, mut handler: F, wrap: W) -> (ScriptedBroker, String)
where
    F: FnMut(&Packet) -> Vec<WsReply> + Send + 'static,
    S: Read + Write,
    W: FnOnce(std::net::TcpStream) -> Result<S, ()> + Send + 'static,
{
    use tungstenite::Message as WsMessage;
    use tungstenite::protocol::frame::{
        Frame,
        coding::{Data, OpCode},
    };

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let uri = format!("{scheme}://{addr}");
    let received = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&received);
    let ending = Arc::new(Mutex::new(None));
    let ended = Arc::clone(&ending);

    let handle = std::thread::spawn(move || {
        let Ok((sock, _)) = listener.accept() else {
            return;
        };
        sock.set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let Ok(stream) = wrap(sock) else {
            return;
        };

        // MQTT over WebSocket negotiates the `mqtt` subprotocol, and the
        // client checks that the server agreed to it, so echo it back.
        type WsRequest = tungstenite::handshake::server::Request;
        type WsResponse = tungstenite::handshake::server::Response;
        type WsErrorResponse = tungstenite::handshake::server::ErrorResponse;

        #[allow(clippy::result_large_err)] // the shape tungstenite's callback requires
        fn add_subprotocol(
            _req: &WsRequest,
            mut resp: WsResponse,
        ) -> Result<WsResponse, WsErrorResponse> {
            resp.headers_mut().insert(
                "Sec-WebSocket-Protocol",
                tungstenite::http::HeaderValue::from_static("mqtt"),
            );
            Ok(resp)
        }

        let Ok(mut ws) = tungstenite::accept_hdr(stream, add_subprotocol) else {
            return;
        };

        let mut buf = BytesMut::with_capacity(1024);
        let mut ver = MqttVersion::V5;
        loop {
            match ws.read() {
                Ok(WsMessage::Binary(data)) => buf.extend_from_slice(&data),
                // Ping/pong and the like are handled by tungstenite itself.
                Ok(_) => continue,
                Err(_) => return,
            }

            while let Some(raw) = match RawPacket::decode(&mut buf) {
                Ok(r) => r,
                Err(_) => return,
            } {
                let Ok(packet) = Packet::from_raw(raw, ver) else {
                    return;
                };
                if let Packet::Connect(c) = &packet {
                    ver = c.version;
                }
                let is_disconnect = matches!(packet, Packet::Disconnect(_));
                recorded.lock().unwrap().push(packet.clone());

                for reply in handler(&packet) {
                    let encode = |pkt: Packet| {
                        let mut out = BytesMut::new();
                        pkt.encode(&mut out, ver).ok().map(|_| out.freeze())
                    };
                    let sent = match reply {
                        WsReply::Binary(pkt) => {
                            encode(pkt).is_some_and(|b| ws.send(WsMessage::Binary(b)).is_ok())
                        }
                        WsReply::Text(pkt) => encode(pkt).is_some_and(|b| {
                            let text = String::from_utf8(b.to_vec()).expect("a UTF-8 packet");
                            ws.send(WsMessage::Text(text.into())).is_ok()
                        }),
                        WsReply::Fragmented(pkt, size) => encode(pkt).is_some_and(|b| {
                            let n = b.len().div_ceil(size);
                            (0..n).all(|i| {
                                let op = match i {
                                    0 => OpCode::Data(Data::Binary),
                                    _ => OpCode::Data(Data::Continue),
                                };
                                let part = b.slice(i * size..b.len().min((i + 1) * size));
                                let frame = Frame::message(part, op, i + 1 == n);
                                ws.write(WsMessage::Frame(frame)).is_ok()
                            }) && ws.flush().is_ok()
                        }),
                    };
                    if !sent {
                        return;
                    }
                }
                if is_disconnect {
                    // What comes after the DISCONNECT tells how the client
                    // closed: a Close frame, or the connection just ending.
                    // A Close frame is to be followed by the end of the
                    // stream. tungstenite answers the frame and reports
                    // `ConnectionClosed` without reading on, so the stream
                    // under it is read here: on TLS, an end without a
                    // `close_notify` is an error there.
                    let ending = match ws.read() {
                        Ok(WsMessage::Close(_)) => match ws.read() {
                            Err(tungstenite::Error::ConnectionClosed) => {
                                match ws.get_mut().read(&mut [0u8; 64]) {
                                    Ok(0) => Ending::CloseFrame,
                                    Ok(_) => Ending::Data,
                                    Err(e) => Ending::Error(format!("after the Close frame: {e}")),
                                }
                            }
                            Ok(_) => Ending::Data,
                            Err(e) => Ending::Error(format!("after the Close frame: {e}")),
                        },
                        Ok(_) => Ending::Data,
                        Err(e) => Ending::Error(e.to_string()),
                    };
                    *ended.lock().unwrap() = Some(ending);
                    return;
                }
            }
        }
    });

    (
        ScriptedBroker {
            uri: uri.clone(),
            received,
            ending,
            negotiated: Arc::default(),
            handle: Some(handle),
        },
        uri,
    )
}
