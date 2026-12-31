# Change Log
#
# Eclipse Paho MQTT Rust library.
#

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased] - v2.0.0

Version 2.0 is a rewrite of the library in pure Rust. It no longer depends on the Paho C library or on the `paho-mqtt-sys` FFI crate; the MQTT protocol is implemented by a new, separately published codec crate, `paho-mqtt-codec`, which has its own [CHANGELOG](paho-mqtt-codec/CHANGELOG.md). (`paho-mqtt-sys` itself is no longer in the repository's v2 branches; it continues to be maintained and released for v1.x users from the v0.14 and v1.x branches.) The public API is kept as close to v1.x as the rewrite allows; the items marked **[Breaking]** below are the places application code may need to change.

### Architecture

- Pure Rust, apart from the crypto library under rustls (aws-lc-rs or ring), which builds with the C compiler Cargo finds; no CMake or OpenSSL build step, except for the `fips` and `openssl-vendored` features. The `bundled`, `build_bindgen`, `ssl`, and `vendored-ssl` features no longer exist.
- Selectable internal async runtime: `tokio` (default) or `smol`. The public API is unchanged by the choice and contains no `async fn`; `AsyncClient` still returns eagerly started `Token<T>` futures and `Client` still blocks on them.
- Transports: TCP, Unix-domain sockets, TLS via rustls (`tls` / `smol-tls`) or OpenSSL (`openssl`, `openssl-vendored`; tokio only), WebSocket and WebSocket-over-TLS (`websocket` / `smol-websocket`).
- **The rustls crypto provider is a feature of its own:** `aws-lc` (aws-lc-rs, on by default), `ring`, or `fips` (aws-lc-rs's FIPS-validated module; needs CMake and Go to build). `tls` and `smol-tls` need one: a build that turns off the default features must name a provider, e.g. `features = ["smol", "smol-tls", "aws-lc"]`, or it fails with a `compile_error!` saying so. `fips` with `ring`, and `fips` without a rustls feature, are also compile errors. With both `ring` and `aws-lc` on, `ring` is used; to leave aws-lc-rs out of the build, turn off the default features. Earlier v2 pre-releases used `ring`, and built aws-lc-rs as well through rustls's default features; now only the chosen provider is built.
- **[Breaking]** MSRV is Rust 1.89; edition 2024.
- **[Breaking]** Per-operation success/failure callbacks are removed. The connection-state callbacks (`connected`, `disconnected`) and the message callback remain, as do the sync and async event streams. `connection_lost` is folded into `disconnected`; see below.

### Protocol

- MQTT v3.1 (`MQIsdp`, protocol level 3) is supported alongside v3.1.1 and v5: `MqttVersion::V3_1`, as in `ConnectOptions::with_mqtt_version(MqttVersion::V3_1)`.
- The client advertises and enforces a maximum inbound packet size (v5 `MaximumPacketSize` in the connect properties), rejecting an oversized packet at the framing layer before its body is buffered.
- The client honours the server's `MaximumPacketSize` from CONNACK: a publish that would exceed it fails its own token with `Error::Protocol(PacketTooLarge)` instead of being sent and causing the server to disconnect. A publish that cannot be encoded (for example, an invalid topic) likewise fails only its own token, leaving the connection up.
- **[Breaking]** **One callback and one event for the end of a connection, with its cause.** `set_connection_lost_callback`, `remove_connection_lost_callback`, `ConnectionLostCallback`, and `Event::ConnectionLost` are removed. The disconnected callback now takes `|cli, cause: DisconnectCause|` in place of `|cli, props, reason_code|`, and the event is `Event::Disconnected(DisconnectCause)`. Every established connection ends with exactly one of them, never two and never none, and `DisconnectCause` says how: `Server(Disconnect)` when the server sent a DISCONNECT (v5), carrying the codec's `Disconnect` with its reason code and properties, now re-exported from the crate root; `Client` when the application's own `disconnect()` closed the connection; or `Error(Arc<Error>)` when the connection was lost or failed, with the error that ended it, which v1.x did not report. `DisconnectCause` implements `Display`. Code that used `connection_lost` moves to the `Error` cause, and code that used `disconnected` to the `Server` cause. Two things are new. First, a `disconnect()` that closes a connection now fires `disconnected` with the `Client` cause and puts it on the event streams and consumers, which v1.x never told; it fires once for the connection, however many `disconnect()` calls there were, and not at all for a `disconnect()` made with no connection up. Second, **check how you handle a session taken over**: when another client connects with the same identifier, a v5 broker announces it with `SessionTakenOver`, which arrives as a `Server` cause, while on a v3 connection, which has no server DISCONNECT, the same takeover arrives as an `Error` cause. The message routes are told of every end — a message callback, stream, or consumer gets its `None`, since it cannot carry a cause and only needs to know the connection is over — and a `disconnect()` gives them one `None` for each call, as in v1.x. Auto-reconnect runs after a `Server` or `Error` cause.
- Packets a broker sends right behind its CONNACK — the queued messages of a session it has just resumed, say — are no longer lost when they arrive in the same read as the CONNACK; they are handled before the client waits on the connection again.
- Large publish payloads (over 16 KiB) are written to the transport from their own buffer, without being copied into the send buffer; QoS 1/2 messages are encoded once for both persistence and transmission.
- **What the server sends is checked against the protocol, and a violation ends the connection** (v5 §4.13, v3.1.1 MQTT-4.8.0-1), with a v5 DISCONNECT saying why — Protocol Error (0x82) unless a more specific code applies. Each of these used to be ignored or accepted:
  - a packet only a client sends (CONNECT, SUBSCRIBE, UNSUBSCRIBE, PINGREQ), a second CONNACK, and a DISCONNECT on a v3 connection, which has no server DISCONNECT;
  - a DISCONNECT with a reason code only a client sends (0x04 Disconnect with Will Message);
  - an acknowledgement that does not fit the message: a PUBACK for a QoS 2 message, a PUBREC for a QoS 1 message, or a PUBCOMP for one whose PUBREC has not come;
  - a SUBACK, or a v5 UNSUBACK, whose reason codes do not number its request's filters; the `subscribe_many()` or `unsubscribe_many()` token fails with `Error::ProtocolViolation`, where it used to resolve `Ok` with too few codes;
  - more unacknowledged QoS 1/2 messages than the client's own Receive Maximum (from the connect properties, 65 535 by default), which is DISCONNECT 0x93. An inbound QoS 2 message read back from the persistence store isn't counted until the server sends a PUBLISH under its identifier: a store can bring back one already completed, whose removal never reached the disk, and no PUBREL would ever release it;
  - with Request Problem Information set to 0 in the connect properties, a Reason String or User Property on anything other than a PUBLISH, CONNACK or DISCONNECT (MQTT-3.1.2-29), an AUTH of the connect handshake included.
- **A CONNACK with Session Present set in answer to a clean start fails the connect** with `Error::ProtocolViolation`, and on v5 the server is sent a DISCONNECT. The server must answer a clean start with Session Present 0 (v5 MQTT-3.2.2-2, v3.1.1 MQTT-3.2.2-1). It used to be ignored, the session treated as new.
- The keep-alive interval runs from the CONNECT, or the last AUTH of the handshake (MQTT-3.1.2-20). It used to start when the session did, after clearing the store for a clean start and handing the `Connected` event to a full stream, so the first PINGREQ could come well after the broker expected traffic.
- The DISCONNECT a client sends always carries a code a client may send. A protocol fault whose own code a DISCONNECT cannot carry, such as `UnsupportedProtocolVersion`, is reported as a Protocol Error; such a DISCONNECT used to fail to encode, so nothing was sent.
- QoS 1/2 messages restored from the persistence store are re-sent in the order they were first sent (MQTT-4.6.0-1), whatever order the store lists its keys in, and PUBRELs in the order their PUBRECs came (MQTT-4.6.0-4; a repeated PUBREC keeps the first one's place), after a reconnect or a restart; PUBRELs used to follow the order of the original PUBLISHes. The order is stored after the packet in each outbound entry, where earlier versions of this client do not look; their entries, which have none, are re-sent after the rest, by packet identifier.

### MQTT v5

- The client now honours the properties the server sends in its CONNACK. **Receive Maximum** caps the in-flight window (narrowed further by `max_inflight`), **Server Keep Alive** replaces the requested keep-alive, **Assigned Client Identifier** becomes the client's identity — reported by `client_id()` and used by later reconnects — **Maximum Packet Size** and **Topic Alias Maximum** bound what is sent, and **Maximum QoS** and **Retain Available** are enforced: a publish above the server's Maximum QoS, or retained when it has no retained messages, fails its token with `Error::ReasonCode(QosNotSupported)` or `(RetainNotSupported)` without being sent (it is not downgraded), where it used to go out and earn a DISCONNECT. A message in flight is held to the limits of the server a resumed session continues on.
- **Topic aliases** work in both directions. An inbound PUBLISH carrying an alias is delivered with the topic name the alias stands for; an outbound alias outside the server's range fails that publish with `Error::ReasonCode(TopicAliasInvalid)` instead of provoking a disconnect, as does a publish with only an alias that the client has never sent along with a topic name. An outbound alias lasts one connection, as the specification says, and the client handles that itself: a message re-sent after a reconnect, or restored from the store, goes out with its topic name and no alias, and a publish with only an alias that was set up on an earlier connection — as `Topic` makes after a reconnect — goes out with the topic name, setting the alias up again.
- **Enhanced authentication** (AUTH) is supported: name an `AuthenticationMethod` in the connect properties and supply `ConnectOptionsBuilder::auth_handler`, and the client answers the broker's challenges until it accepts or refuses. See the new `paho_mqtt::auth` module. Client-initiated re-authentication is not implemented. The server's method is checked: every AUTH, and a successful CONNACK, must name the CONNECT's method, and must name none if the CONNECT did not (MQTT-4.12.0-5, -6). A handler that returns an error, or an answer that cannot be sent (auth data over 65 535 bytes), ends the attempt with a DISCONNECT 0x80 (Unspecified error) to the server, and a protocol fault of the server's during the exchange with one saying what it was; the connection used to be dropped without one.
- When a protocol fault ends a v5 session, the client sends a DISCONNECT carrying the reason code before closing, rather than dropping the socket silently.
- `ConnectResponse` gained accessors for everything the CONNACK can report: `receive_maximum()`, `maximum_packet_size()`, `topic_alias_maximum()`, `maximum_qos()`, `retain_available()`, `wildcard_subscriptions_available()`, `subscription_identifiers_available()`, `shared_subscriptions_available()`, `server_keep_alive()`, `session_expiry()`, `assigned_client_id()`, `response_information()`, `server_reference()`, and `reason_string()`. Each falls back to the specification's default when the property is absent.
- Accessors for the properties the server sends back elsewhere: `reason_string()` on `PublishResponse`, `SubscribeResponse`, and `UnsubscribeResponse`; `Error::reason_string()`, the server's explanation of a refusal carried by `Error::ReasonCode` (looking through `Error::Publish`); and `Message::subscription_identifiers()`, every Subscription Identifier of a received message, since a message matching several subscriptions carries one for each and `get_subscription_identifier()` returns only the first. For a server's DISCONNECT, the codec's `Disconnect` has `reason_string()` and `server_reference()`.
- `AsyncClient::client_id()` and `Client::client_id()` return `String`, as in v0.14, and now report a server-assigned identifier: after a v5 connect with an empty client ID, they give the identifier the server chose.

### TLS, proxies, and runtime

- **`TlsOptions` verifies the broker by default**, as v1.x did (`enableServerCertAuth = 1`): `TlsOptions::default()`, `TlsOptions::new()` and `TlsOptionsBuilder::new()` set both `enable_server_cert_auth` and `verify` to `true`. Turning either off is a deliberate, explicit act.
- `TlsOptions::verify` is implemented: it controls whether the broker's certificate must name the host connected to, independently of `enable_server_cert_auth`, which controls whether the chain is checked at all. Turning it off keeps full chain verification and waives only the identity check — for a broker reached by IP address, through a tunnel, or on a test rig.
- `ConnectOptions::http_proxy` and `https_proxy` are implemented, as in v1.x: a `tcp://` or `ws://` connection is tunnelled through the `http_proxy`, and an `ssl://` or `wss://` one through the `https_proxy`, with an HTTP `CONNECT` request that includes `Proxy-Authorization` when the URI carries credentials. MQTT, the TLS handshake and the WebSocket upgrade all run inside the tunnel, so the broker's certificate is verified end to end. A proxy that refuses fails the connect with `Error::Proxy`, carrying its status line. A proxy URI without a port means port 8080, as in v1.x. `unix://` connections are never proxied, and the proxy environment variables are not read. Proxying works in any build, not only one with WebSocket support.
- The smol backend honours `RuntimeMode`: `Shared(n)` runs the shared executor on `n` threads. `ApplicationRuntime` is refused there by `AsyncClient::new` with `Error::InvalidArgument` and an explanation, as smol has no ambient executor to borrow. With tokio it is refused the same way when the client is created outside a Tokio runtime. Neither panics, and neither does a failure to start the shared runtime or executor threads, which is `Error::Io`.
- **`Client` (the blocking API) now uses the library's own runtime** when left on `RuntimeMode::Auto`, instead of borrowing the caller's. Blocking on a token from the runtime that is driving the event loop could otherwise deadlock. An explicitly chosen mode is unchanged.
- Dropping the last client that uses the library's own tokio runtime no longer panics when it happens inside async code ("Cannot drop a runtime in a context where blocking is not allowed"). That runtime is now shut down in the background in that case, and dropped as before — waiting for its threads — anywhere else.
- `is_topic_filter_valid` applies the codec's rules, including shared subscriptions (`$share/{name}/{filter}`). The same rules are re-exported as `paho_mqtt::topic_rules`, so an application can check a filter before subscribing.
- `TopicMatcher`, `TopicFilter` and `topic_matches` match a shared subscription, `$share/{name}/{filter}`, as its `{filter}`, which is what the server delivers to it: a callback registered under `$share/g/a/+` now gets messages on `a/x`. In a `TopicMatcher` it stays its own entry, under the filter it was inserted with, and a `TopicFilter` keeps and prints the whole filter. This is the MQTT v5 reading, applied whatever the version, since the matchers do not know it: a v3 filter that happens to start with `$share/` is matched the same way.
- On a v3.1 or v3.1.1 connection, `subscribe()` and `unsubscribe()` check filters by that version's rules, where `$share` means nothing: `$share/x` and `$share//a` are ordinary filters there, and no longer refused with `Error::BadTopicFilter`. On v5 they must be well-formed shared subscriptions, as before.
- Pre-shared keys (v1.x `ssl_psk`) are not supported; rustls, the default TLS backend, has no external-PSK support.
- TLS failures are reported as `Error::Tls` whatever their source. Errors building the TLS configuration from `TlsOptions` — a certificate or key the backend rejects, no recognised cipher suite, an encrypted key with rustls, an invalid server name, and every OpenSSL setup error — used to come back as `Error::General` / `Error::GeneralString`, and so never reached the TLS error callback; they now fail the connect with `Error::Tls` and are reported to `on_tls_error` like a refused handshake. A certificate or key file that cannot be opened or read is still `Error::Io`.
- `Error::Tls` carries a `TlsError`, which classifies the failure in the same terms for rustls and OpenSSL. `TlsError::kind()` returns a `TlsErrorKind` — `UntrustedCertificate`, `HostnameMismatch`, `CertificateExpired`, `CertificateNotYetValid`, `HandshakeFailed`, `InvalidServerName`, `Config`, or `Unsupported` — and `Display` and `message()` give the backend's own description. The `on_tls_error` callback receives the same `&TlsError`, so a multi-server connect can see what went wrong on each server, where the connect token has only the last server's error.
- With OpenSSL, a failed handshake is blamed on the server's certificate only when the certificate was being verified. With `enable_server_cert_auth(false)`, a server that refused the client, for example for having no client certificate, used to be reported as `TlsErrorKind::UntrustedCertificate`, because OpenSSL records the verify result even when nothing is verified. And when verifying, OpenSSL's reason is now added to the message for any failure, not only those with a `TlsErrorKind` of their own, so a revoked certificate or one for the wrong purpose says so rather than just "certificate verify failed".
- A TLS 1.3 server's refusal of the client's certificate is reported as `Error::Tls` and passed to `on_tls_error`, with either backend, over `ssl://` and `wss://`. In TLS 1.3 the client has finished its handshake before the server judges its certificate (RFC 8446 §2), so the refusal arrives as an alert on the first read. It used to fail the connect with `Error::Io` (over `wss://`, `Error::WebSocket`) and never reach the callback. A refusal during a TLS 1.2 handshake was already reported this way.
- A connection now ends cleanly: once the DISCONNECT has been written, the client closes its sending side, which sends a TLS `close_notify` (RFC 8446 §6.1) over `ssl://` and `wss://`, a WebSocket Close frame (RFC 6455 §5.5.1) over `ws://` and `wss://`, and a FIN on the socket. The socket used to be dropped straight after the DISCONNECT, so a TLS server saw an unexpected end of stream, and a WebSocket server no Close frame. The close shares the second the DISCONNECT has to be written in. The disconnect token resolves after it, so an application that exits as soon as `disconnect()` returns doesn't cut the close off. A close that fails or times out is only logged, since the DISCONNECT has gone. The client doesn't wait for the server's own close.
- With OpenSSL, `enabled_cipher_suites` can name TLS 1.3 suites (`TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`, `TLS_CHACHA20_POLY1305_SHA256`, `TLS_AES_128_CCM_SHA256`, `TLS_AES_128_CCM_8_SHA256`) alongside an OpenSSL cipher list for TLS 1.2 and earlier, separated by `:`, `,`, or spaces. They used to be passed to the TLS 1.2 list, where OpenSSL refused them, so TLS 1.3's suites couldn't be chosen. Naming only TLS 1.3 suites also requires TLS 1.3. A list naming none leaves TLS 1.3 on with its default suites, as before.
- With OpenSSL, any certificate in the trust store is a trust anchor, as with rustls: trusting an intermediate CA alone accepts the server certificates it issued. OpenSSL used to insist on a chain up to a self-signed root (it now sets `X509_V_FLAG_PARTIAL_CHAIN`). This applies to the system's CA certificates too.
- The `openssl` and `openssl-vendored` features need OpenSSL 1.1.1 or later.
- `TlsOptions::ca_path` logs each file in the directory that it passes over, one it can't read or with no certificate in it, at debug level, with either backend. They used to be passed over without a word.
- With rustls, the library reads the certificate and key files whole and then parses them, as it does for OpenSSL, which fixes four things:
  - A file in `ca_path` that opens but can't be read, such as one on a failing disk, is passed over. The reader used to retry it without end, keeping a thread busy for as long as the process ran, and one more for each connect attempt.
  - A `trust_store` or `key_store` with no PEM certificate in it, a DER file among them, fails the connect with `Error::Tls` of kind `Config`, saying "no certificate found in" and naming the file, as with OpenSSL. A trust store with nothing in it used to be accepted, and the handshake then blamed the server for being untrusted; a key store, the server for refusing the client.
  - A damaged certificate or key file is `Error::Tls` of kind `Config`, naming the file, rather than `Error::Io` with a bare base64 error. `Error::Io` is again only for a file that can't be opened or read.
  - An encrypted private key, in either PEM form, fails as `Unsupported`, saying that rustls can't read it and the `openssl` feature can. It used to be reported as "no private key found", or as an I/O error. A `private_key_password` set for a key that isn't encrypted is ignored, as with OpenSSL; it used to fail every connect, even with no key.
- With rustls, the system's CA certificates no longer fail connects that don't need them. Those that can't be loaded, such as an `SSL_CERT_FILE` that doesn't exist, are logged as warnings and passed over, and the rest are used; they used to fail every connect with `Error::Io`, even one with its own `trust_store` or with `enable_server_cert_auth(false)`. One malformed entry no longer costs the rest of its file. With `enable_server_cert_auth(false)` they aren't loaded at all. A connect that checks the server's certificate and is left with no CA certificate to trust fails with `Error::Tls` of kind `Config`, "no trusted CA certificates", saying why, such as a container with none installed; it used to look like an untrusted server at the handshake.
- The `rustls-pemfile` dependency is gone; it is no longer maintained (RUSTSEC-2025-0134). `rustls-native-certs` is updated to 0.8, and both TLS backends now use `openssl-probe` 0.2.
- With rustls, a self-signed server certificate marked as a CA (`CA:TRUE`), as `openssl req -x509` makes by default and as small and test installations commonly use, is trusted when it is itself in `trust_store` or `ca_path`, as with OpenSSL. Its name is still checked, unless `verify(false)`, and so are its dates. rustls used to refuse it whatever the options, with `CaUsedAsEndEntity`, leaving only `enable_server_cert_auth(false)`, which checks nothing. One that isn't in the trust store is still refused, now as `TlsErrorKind::UntrustedCertificate` rather than `HandshakeFailed`, with a message saying to add it to the trust store or reissue it with `CA:FALSE`.
- Over `ws://` and `wss://`, a packet may be as large as over any other transport. The WebSocket frame and message limits follow the largest packet the client accepts, 256 MB unless the v5 connect properties set a Maximum Packet Size, and are never below tungstenite's own 16 MiB a frame and 64 MiB a message, which used to apply: a larger packet dropped the connection, and a QoS 1 or 2 one was sent again, and refused again, on every reconnect. tungstenite reserves room for a whole frame once it has read the frame's header, so a server can now make the client reserve up to about 257 MB, where it was 16 MiB; a Maximum Packet Size lowers that, to 16 MiB at the least.
- A WebSocket text frame from the server ends the connection with an error, as MQTT requires (MQTT-6.0.0-1); MQTT goes in binary frames. Its contents used to be read as MQTT, so a PUBLISH in one was delivered.
- With rustls, `enabled_cipher_suites` takes the TLS 1.3 suites by their names in RFC 8446 (`TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`, `TLS_CHACHA20_POLY1305_SHA256`), which OpenSSL also takes, so a list of TLS 1.3 suites works with both backends; only rustls's own spelling (`TLS13_AES_128_GCM_SHA256`) used to work. Names may be separated by spaces too, as with OpenSSL. A name that matches no suite the build offers is logged as a warning; it used to be dropped without a word, leaving fewer suites than asked for.
- With OpenSSL, a host name ending in a dot, as a fully qualified name may (`broker.example.com.`), is matched against the server's certificate without the dot, and sent without it in SNI, as with rustls. OpenSSL used to refuse every certificate for it as a `HostnameMismatch`.
- The TLS error callback (`TlsOptions::on_tls_error`) is called for every server whose TLS handshake fails during a connect to a list of servers. It used to be called only when the *last* server tried failed that way, so a handshake failure on any earlier server went unreported.
- With OpenSSL, the default trust store is found the way rustls finds it: `SSL_CERT_FILE` and `SSL_CERT_DIR`, then the places Linux and the BSDs usually keep CA certificates, such as `/etc/ssl/certs` (through `openssl-probe`). OpenSSL on its own looks only in the directory it was built with, which for `openssl-vendored` is `/usr/local/ssl`, absent on most systems, so a vendored or static build trusted no public CA unless one of those variables was set. And `disable_default_trust_store(true)` now takes effect with OpenSSL; it was ignored, the system's certificates being loaded whatever it said.
- With OpenSSL, the library reads the certificate and key files itself and hands OpenSSL the parsed contents, which fixes five things:
  - The client sends its whole certificate chain: the `key_store` file holds the client's certificate first, then any intermediates. Only the first certificate used to be sent, so a server that trusts only the root refused a certificate issued by an intermediate CA. rustls already sent the chain.
  - An encrypted private key with no `private_key_password` fails the connect with an `Error::Tls` that says so. OpenSSL used to prompt for the password on the terminal, blocking the client past its `connect_timeout`.
  - A NUL character in `private_key_password`, `enabled_cipher_suites`, or the host name, or a certificate path that isn't UTF-8, is an error and no longer panics inside the `openssl` crate. A panic there used to stop the client's event loop, so every later `connect()` failed too. `TlsOptions` with a NUL in `enabled_cipher_suites` are now refused by `connect()` with `Error::InvalidArgument`, with either backend.
  - A private key that doesn't belong to the client certificate is refused, including a key of another type, such as an RSA key with an ECDSA certificate, which OpenSSL used to accept without a word.
  - A `trust_store`, `key_store`, or `private_key` file that doesn't exist is `Error::Io`, as with rustls and as documented, rather than `Error::Tls`.
- The TLS configuration for a connection attempt is built on a short-lived thread of its own, with either backend and runtime, instead of on the event loop. Building it reads the certificate and key files and parses the system's CA certificates, some tens of milliseconds each time. Meanwhile every other client on the runtime used to wait, and a file on a hung network mount stalled them all, and kept `connect_timeout` from firing. Now the attempt fails at `connect_timeout` and the other clients carry on. The configuration is still built for each attempt, so a client that stays up picks up renewed certificates. A client builds one configuration at a time: while a read is stuck, its later attempts wait for it and fail at `connect_timeout`, rather than each leaving another thread blocked on the same read. Once the read ends, the next attempt reads the files afresh.

### Sessions and persistence

- In-flight QoS 1/2 messages now belong to the session rather than to one connection: they survive a dropped connection and are re-sent, in publish order and with DUP set, on the reconnect that resumes the session — with or without a persistence store. Previously every reconnect dropped them and failed their tokens. That holds for a reconnect the application makes, too, after a `disconnect()` or a loss without auto-reconnect: the publish tokens stay pending until the next `connect()` answers them (or fails them with `Error::SessionNotResumed` if the server did not keep the session), and inbound QoS 2 messages awaiting PUBREL are delivered when it arrives. A session that ends with its connection — a v3 clean session, or a v5 session whose Session Expiry Interval is 0 (the default) when the connection closes, as set by the CONNECT, the server's CONNACK, or the client's DISCONNECT — takes its state with it: in-flight publishes fail with `Error::SessionNotResumed` as the connection closes, and nothing of it is re-sent on a later connection, as v3.1.1 §3.1.2.4 and v5 §3.1.2.11.2 require.
- A QoS 2 message that the server has taken delivery of (PUBREC) is completed by re-sending the **PUBREL**, never the message. Its persisted entry is replaced with the PUBREL at that moment, so a crash cannot resurrect a message the server already holds.
- The CONNACK's Session Present flag is honoured. When the server did not resume the session — and a clean start never resumes one; a server that says otherwise fails the connect (see Protocol) — the client discards its half of it, as the specification requires (§3.1.2.4; v5 §3.2.2.2): outstanding QoS 1 and QoS 2 publishes fail with the new `Error::SessionNotResumed`, rather than being re-sent into a session the server says does not exist or hanging on an acknowledgement that cannot come, and inbound QoS 2 state is dropped. Whether such a message arrived is unknown; publish it again if it must be delivered. This is the same with or without a persistence store.
- A `subscribe()` or `unsubscribe()` still waiting for its acknowledgement when the connection drops is sent again once auto-reconnect succeeds, whether or not the server resumed the session, and its token resolves with the new connection's answer. It used to fail with `Error::Disconnected`; v1.x did not re-send it either. Both are safe to repeat: the server replaces an existing subscription to the same filter, and acknowledges an unsubscribe that matches nothing (v5 reason code `NoSubscriptionFound`). If the server had already processed the first one, matching retained messages may be delivered a second time. A `disconnect()`, or a lost connection without auto-reconnect, still fails it.
- **[Breaking]** **`restore_messages` defaults to `false`**, where v1.x restored by default: restoring a store after a restart is now opt-in. Without it, the client's first connect attempt clears the persistence store, as v1.x did with `restoreMessages` off, so **a restart discards whatever was stored**: an earlier run's in-flight messages, and its publishes that were never sent, are neither sent nor left for a later run. An application that relies on messages surviving a restart must call `restore_messages(true)`. A store that cannot be cleared is logged and left unread, and the client still connects.
- Publishes the client has taken on but not yet sent are written to the persistence store, as v1.x wrote its command queue, so with `restore_messages(true)` they survive a restart: those buffered while disconnected (`send_while_disconnected`), and those waiting for room in the in-flight window (`max_inflight`, or the server's Receive Maximum). Each is stored, as a `q{n}` entry, when the client accepts it, and removed once it is sent, when its in-flight entry takes over. A restored publish goes out once the client connects, after the restored in-flight messages and ahead of anything published since, in the order it was made; nobody holds its token, so its outcome is logged. All are restored, even past `max_buffered_msgs`, with a warning; publishes made while disconnected are then refused until the buffer is back under the limit. A publish dropped from the buffer (by `delete_oldest`, say) loses its entry. They used to be held in memory only.
- `persist_qos0` has its v1.x meaning again: with it on, the default, QoS 0 publishes buffered while disconnected are stored as QoS 1 and 2 ones are; with it off, they are held in memory only. It never drops a message: with `send_while_disconnected` on, a QoS 0 publish made while disconnected is buffered for the next connection either way.
- Connecting with `clean_start` removes the earlier session's entries from the persistence store, instead of restoring state for a session the server has already discarded. Unsent publishes are not part of the session, and stay, to be sent, as in v1.x.
- The persistence store is opened once, by the client's first connect attempt, and kept open until the client is dropped, as v1.x kept it from the client's creation; it used to be opened by each connect and closed when the connection ended. Publishes made before the first connect attempt are stored once it has opened the store.
- Restoring a persistence store says what it could not restore. Each entry that cannot be used — a key this client does not write (such as one v1.x left in a custom store), an unreadable value, a corrupt or wrong-type packet, a missing or mismatched packet identifier — is logged as a warning with its reason and skipped, and so is any other file in a `FilePersistence` directory, whatever its name. A summary then says how many messages were restored and how many lost. A store that cannot be listed fails the connect with `Error::Persistence`, before anything is sent to the broker, rather than looking like an empty one; its messages are still there once the fault is fixed. To connect without them, turn off `restore_messages`, which doesn't read the store. With it on, a clean start reads the store too, for its unsent publishes. An inbound QoS 2 entry with no packet identifier is now refused; it used to be restored under the invalid identifier 0.
- `FilePersistence` names each client's store directory `<client_id>-<server_uri>-<hash>`: the two made safe for a path and cut short if long, then a hash of both exactly as given. Two clients whose IDs and URIs differed only in characters replaced to make the name safe, or in where a `-` fell between the two, used to share a store, restoring and publishing each other's messages and clearing each other's store on a clean start; and a long client ID made the connect fail. The store is opened under the URI the client was created with, so a client with several servers keeps one store for all of them. v1.x named the directory differently (`<client_id>-<server_uri>`, without the URI's scheme), so a file store it left behind is not opened, and nothing is logged about the messages in it: let in-flight messages drain before upgrading.
- A `ClientPersistence` that panics no longer brings the client down. The call fails with `Error::Persistence` carrying the panic's message — an outbound message that could not be stored is logged and sent anyway, as for any store error — and the store goes on being used, its lock recovered if the panic poisoned it. A store that hangs holds up a connection attempt for no longer than `persist_timeout`, after which the attempt fails with `Error::Persistence`.
- `FilePersistence` writes each entry to a temporary file (`<key>.tmp`) and renames it into place, so a crash while an entry is written or replaced leaves its previous value. Before, a QoS 2 message's entry was truncated and rewritten when its PUBREC arrived, and a crash in between left it empty: the next run skipped it and never sent the PUBREL, so the server never released the message. A temporary file left by a crash is removed when the store is opened, and a key ending in `.tmp` is refused.
- With `Durability::Durable`, `FilePersistence` also flushes the store's directory after each batch, and the parent of each directory it creates, so that new entries' names survive a power loss as well as their contents. POSIX promises that only for a flushed directory. Unix only; Windows needs no such step.
- New `MemPersistence`, a `HashMap`-backed `ClientPersistence` for tests and for applications that want the bookkeeping without touching a filesystem.

### Behaviour

- **[Breaking]** `CreateOptionsBuilder::max_buffered_messages(n)` keeps `n` as given. It used to raise a value below 4 to 4, which the C library needed even while connected, and for 0 also turn `send_while_disconnected` off, so the result depended on the order of the two calls. Now 0, set with the builder or in the `CreateOptions::max_buffered_msgs` field, buffers nothing: a publish made while disconnected fails at once with `Error::Disconnected`, whatever the other offline settings say, and `delete_oldest_messages` can no longer keep one message in a buffer of 0. The limit applies only to publishes held while disconnected, as the documentation now says.
- `connect()` refuses an empty client ID where the protocol version cannot use one: on v3.1 always, and on v3.1.1 without a clean session (MQTT-3.1.3-7). It fails with `Error::InvalidArgument` before anything is sent, where the broker used to refuse the connection. v5, where the server may assign an identifier, is unchanged.
- `disconnect()` refuses a reason code a client may not send in a DISCONNECT — one only a server sends, such as `ServerShuttingDown`, `SessionTakenOver` or `UseAnotherServer` (§3.14.2.1), or one a DISCONNECT cannot carry at all — with `Error::InvalidArgument`.

- A `subscribe()` or `unsubscribe()` the client cannot send fails its own token and leaves the connection up. A topic filter that isn't valid (`a/#/b`, `a+`, an empty string) fails with `Error::BadTopicFilter`, and an empty list, a property the packet cannot carry or an invalid value, or No Local on a v5 shared subscription (`$share/...`, MQTT-3.8.3-4), with `Error::InvalidArgument`, all before anything is queued; a request over the server's `MaximumPacketSize` fails with `Error::Protocol(PacketTooLarge)`, as a publish already did. Each of these used to end the connection, with a v5 DISCONNECT telling the broker that *it* had broken the protocol, and fail the token with `Error::Disconnected`. More generally, a session that ends because the client cannot send a packet of its own now says "unspecified error" (0x80) in its DISCONNECT, rather than a reason code that blames the server. Likewise, a message or (un)subscribe re-sent on reconnecting that is too large for the new server now fails alone; it used to fail every attempt to resume the session.
- **[Breaking]** An acknowledgement carrying an error reason code fails the operation's token with `Error::ReasonCode(code, properties)` — for `publish()` (PUBACK or PUBREC/PUBCOMP), `subscribe()`, and `unsubscribe()` — matching how a refused CONNACK fails `connect()`. `subscribe_many()` and `unsubscribe_many()` still resolve `Ok` with one code per filter, since they may succeed partially. Previously PUBACK, SUBACK and UNSUBACK errors resolved `Ok` with the code inside the response while PUBREC errors failed the token.
- `ConnectOptions::connect_timeout` is honoured (default 30 s) and bounds the whole attempt — TCP connect, TLS/WebSocket handshake, CONNECT and CONNACK — failing the token with `Error::Timeout`. Zero disables it. `disconnect()` called during a pending connect cancels the attempt at once; a second `connect()` while one is in progress fails with `Error::ConnectInProgress`.
- **[Breaking]** The timing options are used as given, where v1.x clamped them. `keep_alive_interval`, `connect_timeout` and the disconnect `timeout` all accept `Duration::ZERO`, which **disables** the keep-alive or the timeout — v1.x clamped zero to 1 s (1 ms for disconnect) and so gave no way to switch either off. The two timeouts are the client's own timers, so sub-second values work; the keep-alive travels as a `u16` of seconds, so it is rounded, with a non-zero interval under a second becoming 1 s rather than 0, which would have switched keep-alive off instead of speeding it up.
- `MessageBuilder` sets the common v5 publish properties one at a time: `message_expiry(Duration)` (a fractional second rounds up; saturates at `u32::MAX` seconds), with `message_expiry_interval(u32)` in seconds and `message_expiry_minutes`, `message_expiry_hours`, and `message_expiry_days`, which take a `u32` count and saturate, `content_type`, `response_topic`, `correlation_data`, `payload_format_utf8(bool)`, and `user_property(k, v)`. Each replaces a value already set, except `user_property`, which adds one, since user properties may repeat. `properties()` replaces the whole collection, so call it first. `From<MessageBuilder>` is implemented for `Message`, the same as `finalize()`, and for `Option<Message>`, so a builder passes straight to `ConnectOptionsBuilder::will_message`. `publish()` and `try_publish()`, on `AsyncClient` and `Client`, take `Into<Message>`, so they accept a builder too: `cli.publish(MessageBuilder::new().topic("t").payload("x"))`.
- `ConnectOptionsBuilder` sets the other common v5 connect properties one at a time: `receive_maximum(u16)`, `maximum_packet_size(u32)`, and `topic_alias_maximum(u16)` — the inbound limits, which the client enforces — `request_problem_info(bool)`, `request_response_info(bool)`, and `user_property(k, v)`. Each replaces a value already set, except `user_property`, which adds one. A Receive Maximum or Maximum Packet Size of 0 fails the connect with `Error::InvalidArgument`.
- `ConnectOptionsBuilder::will_delay(Duration)` and `will_delay_interval(u32)` set the v5 Will Delay Interval, so a brief network drop doesn't publish the Will. The builder holds the delay and puts it into the Will when the options are built, so it may be set before or after `will_message()`; a delay with no Will fails the connect with `InvalidArgument`, as does a Will Delay Interval among the connect properties.
- `DisconnectOptionsBuilder` gains `reason_string`, `user_property`, and the same session expiry setters as `ConnectOptionsBuilder` — `session_expiry(Duration)`, `session_expiry_interval(u32)`, and `session_expiry_minutes` / `_hours` / `_days` — which change the expiry the CONNECT set. Each replaces a value already set. A non-zero expiry when the CONNECT asked for 0 is refused by `disconnect()` with `Error::InvalidArgument`, as before. `From<DisconnectOptionsBuilder>` is implemented for `DisconnectOptions`.
- `ConnectOptionsBuilder` and `DisconnectOptionsBuilder` convert into their options, by value and from `&mut` (what a chain of their setters returns), and, by value and from `&mut`, into the `Option` that `connect()` and `disconnect()` take, so a chain passes without `finalize()`: `cli.connect(ConnectOptionsBuilder::new_v5().session_expiry_hours(1))`, `cli.disconnect(DisconnectOptionsBuilder::new().reason_string("bye"))`. So does a builder held in a variable, which then moves rather than being copied (`cli.connect(builder)`), and one with no setters called (`cli.connect(ConnectOptionsBuilder::new_v5())`).
- `SubscribeOptionsBuilder` converts into `SubscribeOptions`, by value and from `&mut`, so a chain of its setters can be passed to `subscribe_with_options` and the `Topic` subscribe helpers without `finalize()`. `SubscribeOptions` is now `PartialEq` and `Eq`, and the builder's setters document the three options and that each is MQTT v5 only.
- `TlsOptionsBuilder` converts into `TlsOptions`, by value and from `&mut`, and into the `Option` that `ConnectOptionsBuilder::tls_options` takes, so a chain of its setters passes without `finalize()`: `.tls_options(TlsOptionsBuilder::new().trust_store("ca.crt"))`. It is now `Clone` and `Debug`, as `TlsOptions` is; its `Debug` output leaves out the private key password, as the options' does. `ConnectOptionsBuilder` is now `Debug` too, leaving out the password and other secrets as `ConnectOptions` does, so every options builder is.
- New `ConnectOptionsBuilder::session_expiry(Duration)` sets the v5 Session Expiry Interval in the connect properties, replacing any already there. A fractional second rounds up, and a duration past `u32::MAX` seconds, `Duration::MAX` included, is sent as `u32::MAX`, a session that never expires. `session_expiry_interval(u32)` sets it in seconds, and `session_expiry_minutes`, `session_expiry_hours`, and `session_expiry_days` take a `u32` count of those units, saturating at `u32::MAX`.
- Auto-reconnect backs off correctly from a zero `min_retry_interval`. The delay doubled on each failure and was capped at `max_retry_interval`, but doubling zero is zero, so `automatic_reconnect(Duration::ZERO, ..)` retried with no pause at all for as long as the broker stayed down. A zero minimum still means the first retry waits for nothing; the backoff then starts at 100 ms and doubles from there.
- **[Breaking]** `automatic_reconnect` with a `max_retry_interval` below `min_retry_interval` is refused by `ConnectOptions::check()`, and so fails the connect token: the delay would shrink on the first failure, and there is no sensible way to guess which value was meant. Equal values are accepted, as a fixed retry interval with no backoff.
- `Token<T>` is now a proper shared handle: every clone resolves with the same result, `try_wait()` no longer consumes it, and a completed token can be awaited again. `Error` implements `Clone` to make this possible (an `io::Error` is cloned as a new error of the same kind and message).
- A Will's MQTT v5 properties (Will Delay Interval, Message Expiry, Content Type, user properties, …) are sent; they were dropped. Setting them on a v3 connection is `Error::WrongMqttVersion`.
- `ws://` and `wss://` URIs are refused with `Error::WebSocketNotSupported` when the client is built without a WebSocket feature, rather than being silently treated as plain TCP or TLS.
- A failure while restoring persisted messages on (re)connect is now reported as a lost connection (`disconnected` callback with an `Error` cause, auto-reconnect if enabled) instead of leaving the client reporting itself connected with no session.
- Persisted QoS 1/2 messages re-sent on connect respect `max_inflight`, queuing behind the limit like new publishes.
- With all 65 535 packet identifiers in use, a QoS 1/2 publish, `subscribe()` or `unsubscribe()` now waits until an acknowledgement frees one. Previously the event loop could search for a free identifier forever. Identifiers are 16 bits with 0 reserved, so no more than 65 535 exchanges can ever be outstanding; accordingly `max_inflight(0)` now means 65 535 on every protocol version (v3 used to treat it as unlimited).
- Packet identifiers are never reused while the previous operation with that identifier is still unacknowledged.
- A QoS 2 publish refused at PUBREC is removed from persistence, so it is not re-sent on the next connect.
- `AsyncClient` no longer relies on `unsafe impl Send/Sync`; `UserPersistence` holds its store behind a `Mutex` so the types are thread-safe by construction.
- **[Breaking]** **Streams and callbacks no longer displace each other.** In v1.x every stream was a callback underneath — the only way to get anything out of the Paho C library — so `get_stream()` and `set_message_callback()` quietly cancelled one another, `start_consuming_events()` claimed all four callback slots, `stop_consuming()` removed a message callback it had never installed, and `remove_message_callback()` closed the application's message stream, whose sender lived inside the callback. The runtime now feeds the application's channels itself, and the callbacks are the application's alone. Every stream, every consumer and the callback receive each message; several streams may be live at once, where a second `get_stream()` used to close the first; and a stream ends when its receiver is dropped, or on `stop_stream()`.
- `stop_stream()` closes every stream and consumer the client feeds and leaves the callbacks alone. It reaches the event loop as a message, so an async stream's channel closes a moment later rather than synchronously; the synchronous consumers close at once.
- `Event` implements `Clone` and `Debug`.
- `ConnectOptions`' `Debug` output no longer shows the secrets it may hold, so options can be logged safely: the password, the values of the HTTP headers (a WebSocket `Authorization` header, say), the user name and password in a proxy URI, the v5 Authentication Data property, and the TLS private key password each print as `<redacted>`, showing only that they are set. They used to be printed in full. `TlsOptions`' own `Debug` hides the key password the same way, and an error about a malformed proxy URI quotes it with the credentials replaced, even when the password holds an unescaped `/`.
- While a `disconnect()` with a timeout waits for in-flight operations, new operations are answered at once instead of waiting for it to finish: a `publish()` is buffered for the next connection if offline buffering applies and fails with `Error::Disconnected` otherwise, a `subscribe()` or `unsubscribe()` fails with `Error::Disconnected`, a `connect()` runs as soon as the disconnect completes, and a second `disconnect()` completes with the first. They used to sit unanswered until the disconnect's timeout ran out. `is_connected()` is false from the moment the disconnect starts; `state()` reports `Disconnecting`.
- `is_connected()` no longer reports a connected client as disconnected after an automatic reconnect. The callback thread also cleared the connected flag when it handled a lost connection, and when it was busy — a slow message callback, say — that could happen after the client had already reconnected, leaving the flag wrong until the next connection change. The connection state now has one writer, the client's event loop.
- A completed `disconnect()` ends every message stream (`get_stream()`) and consumer (`start_consuming()`) with a `None`, as it ends the message callback's, so a loop that reads until `None` finishes; as in v1.x, where every stream was the message callback underneath. The streams stay open, and the next connection feeds them again; event streams are not told. These `None`s had been lost when the streams stopped being callbacks.
- The `None` with which `disconnect()` ends the message callback's stream is delivered from the client's dispatcher thread once the disconnect has completed, after every message the connection delivered, as for a lost connection or a server's DISCONNECT. It used to be called from the thread calling `disconnect()`, before it returned, where it raced the dispatcher: a message arriving meanwhile could find the callback missing and be dropped although acknowledged, or the `None` itself was skipped.
- `disconnect()` refuses DISCONNECT properties the server would not accept, with `Error::InvalidArgument`: one a DISCONNECT cannot carry, or a non-zero Session Expiry Interval when the CONNECT asked for 0, which the server does not take for a DISCONNECT at all. A DISCONNECT too large for the server's Maximum Packet Size is sent without its Reason String and User Properties, as the specification says; one that cannot be sent even then fails the token. Each of these used to report success while no valid DISCONNECT reached the server, which then published the Will.
- A message carrying a Subscription Identifier is refused by `publish()` / `try_publish()` with `Error::InvalidArgument`, since a client may not send one (MQTT-3.3.4-6); a server answered it with a DISCONNECT. Messages received from a subscription carry them, so remove the property (`msg.props.remove(PropertyId::SubscriptionIdentifier)`) before publishing one on.
- `publish()` / `try_publish()` refuse a message whose topic isn't a topic name (a wildcard, a NUL, or empty without a Topic Alias), or that carries a property a PUBLISH cannot have (`ServerKeepAlive`, say), with `Error::InvalidArgument`, `try_publish()` handing the message back. These used to be queued, failing the token when the PUBLISH wouldn't encode. The checks are those of the new `Message::check()`. Property values are still left to the session, so that an unusable Topic Alias is reported as `TopicAliasInvalid`.
- WebSocket and proxy settings are no longer mangled in silence. An HTTP header that HTTP does not allow fails `connect()` with `Error::InvalidArgument` naming it; it used to be dropped from the WebSocket handshake. Percent-escapes in a proxy URI's user name and password (`http://user%40corp:p%3Ass@proxy`) are decoded before they go into `Proxy-Authorization`; they used to be sent as written, and a malformed one is now `Error::InvalidArgument`.
- TLS options that cannot work fail `connect()` with `Error::InvalidArgument`, instead of being ignored or garbled: a `private_key` without the `key_store` holding its certificate (both backends used to connect without a client certificate), and an ALPN protocol name that is empty or over 255 bytes (OpenSSL used to send a malformed list). With OpenSSL, `ca_path` now uses every certificate in each file, as with rustls, rather than only the first.
- Server URIs are parsed as URIs: the host and port end at the first `/`, `?` or `#`. A WebSocket URI keeps its query for the HTTP request (`ws://host:9001?x` used to be refused, the query taken for part of the port). Anything after the host and port of a plain MQTT URI other than a bare `/` — a path, a query — is refused with `Error::InvalidArgument`, as is a fragment in any URI, since none could be sent; a path there used to be ignored. So is user information (`tcp://user@host`, which used to be taken for the host name): MQTT credentials go in `ConnectOptions`.
- The server URI a client is created with is checked by `AsyncClient::new` / `Client::new`, as in v1.x, rather than only by each `connect()`: one that cannot be parsed, or names an unknown scheme, fails with `Error::InvalidArgument`, and one for a transport the build does not include with `Error::TlsNotSupported` or `Error::WebSocketNotSupported`. An empty URI is still accepted, for a client whose servers come with the connect options.
- Server and proxy URIs can name an IPv6 address, in brackets as in any URI: `tcp://[::1]:1883`, `ssl://[2001:db8::1]`, `ws://[::1]:9001/mqtt`, `http://[::1]:3128`. The brackets come off for the connection and the TLS certificate check (against the address), and go back on in a WebSocket URL, the HTTP `Host` header, and a proxy's `CONNECT` line. An IPv6 address without brackets is refused with `Error::InvalidArgument`, since its colons cannot be told from the port's; so is a URI with no host.
- `TopicMatcher` fixes. `matches()` yields both a filter's own value and that of a `#` below it (with `a/b` and `a/b/#` both present, the topic `a/b` matches both, as `topic_matches()` already said), and is no longer cut short by an entry that had been removed. `remove()` removes the nodes it leaves empty, so `is_empty()` is true once every entry has been removed; `prune()` is no longer needed for that.

### Performance

- **Write pipeline.** Outbound packets are queued and written by the event loop as soon as the socket accepts them, so whatever piles up during one write goes out together in the next, as a single vectored write. A packet sent on an idle connection still goes out at once, with the same syscalls as before: there is no timer and no Nagle-style delay. Against a broker that acknowledges instantly, pipelined QoS 0 publishing went from about 110K to 1.4–1.6M messages per second, and pipelined QoS 1/2 (with the in-flight change below) from 50–100K to 450–630K; see `bench/`. Against a real broker the broker sets the pace, but the client's CPU per message falls several-fold.
- A QoS 0 publish token now resolves once its bytes have been handed to the transport *and flushed*. Over plain TCP and Unix sockets, whose flush does nothing, that is the write itself, as before; over TLS and WebSocket it is after the record or frame has gone out, which is stricter. If the connection fails before then, the token fails with `Error::Disconnected`.
- Several MQTT packets may share one WebSocket frame, as the MQTT specification allows (§6 in v3.1.1 and v5). Frames are capped at about 64 KiB. Note that mosquitto 2.0 handles a whole frame at once and may drop QoS 0 messages it cannot queue for slow subscribers; a sender that bursts QoS 0 over WebSocket can see more of that than before simply because it now sends faster.
- **WebSocket is on tungstenite 0.30**, through `tokio-tungstenite` 0.30 and `async-tungstenite` 0.35; the tokio and smol backends were on tungstenite 0.24 and 0.23. Frames arrive as `Bytes` and are no longer copied into a vector, so receiving 4 KiB messages over `ws://` is about 40% faster, on either runtime. Each connection reads in 16 KiB, the client's read size for other transports, rather than tungstenite's 128 KiB, which measured as fast.
- A write blocked on a full socket no longer stops the client reading: inbound messages, acknowledgements and keep-alive carry on, and a peer that is itself blocked writing to the client can no longer deadlock the connection.
- **Reads are 16 KiB.** The inbound buffer used to settle at about 4 KiB, so a burst cost a system call every few packets. Receiving 1 KiB messages is now about 50% faster (`sub`: +53% on tokio, +44% on smol, CPU per message −30%), and small messages a few percent; single-message latency is unchanged. The smol backend also stopped zeroing a fresh 4 KiB array on every read, keeping one buffer per connection instead.
- **The runtime delivers to the application's streams directly.** A message bound for `get_stream()` or `get_event_stream()` no longer travels through the event channel and the callback-dispatcher thread to reach it: the event loop sends it to the stream, one thread hop and one channel fewer per message. Callbacks and the synchronous consumers of `start_consuming*()` are still fed by the dispatcher thread, since a callback may block and a `crossbeam` receiver cannot be awaited; while neither exists the event loop does not touch that path at all.
- **No bounded consumer drops messages any more.** A full `get_stream(Some(n))` or `get_event_stream(Some(n))` used to discard the message with a log line, *after* its PUBACK had gone to the broker — a QoS 1 or 2 message acknowledged but never delivered. The client now stops reading from the broker until the application takes what is there, and acknowledges only what it has handed over. A full bounded `start_consuming_events(Some(n))` blocks the dispatcher thread, which reaches the session the same way. An unbounded stream never blocks the client but grows behind a consumer that falls behind, as before.
- A stall is logged: when the application stops taking messages the client records it, and reports how long it lasted when reading resumes.
- **The persistence store runs on its own thread.** `FilePersistence` wrote each QoS 1/2 message from the event loop, which on the tokio backend with `RuntimeMode::Auto` meant blocking one of the *application's* worker threads on a disk. A store that may block now gets a thread of its own and an ordered queue, and the client holds a message's bytes back until the store has it — so "persist before send" is unchanged, and a burst of publishes reaches the store as one batched call. A store that cannot block says so with the new `ClientPersistence::is_blocking`, and keeps running inline; `MemPersistence` does.
- **File persistence keeps each client's messages in one file.** `PersistenceType::File` and `FilePath` now use the new `LogPersistence`, an append-only log (`store.log`) in the client's store directory, in place of `FilePersistence`'s file per message. Storing a burst of messages is one write, and with `Durability::Durable` one flush, so pipelined QoS 1 publishing with persistence on is about 12 times as fast (22K to 270K messages a second, tokio) and QoS 2 about 20 times, at a twelfth of the CPU per message. Each record is checksummed, chained to the one before, so recovery after a crash stops cleanly at a torn write or at records left from earlier use of the space. The log is preallocated (256 KiB by default; `LogPersistence::with_initial_size` and `with_max_size` change that), starts again from the beginning whenever it is empty, and is compacted, or doubled, when it fills. A store is locked by the process using it; a second process fails to open it with `Error::Persistence`. Entries a `FilePersistence` left in the directory are moved into the log the first time it is opened. The removal of an acknowledged message is held back and written with the next message stored, when the store is closed, or once 64 are waiting, so after a crash a few acknowledged messages may be sent again, which QoS 1 allows. `FilePersistence` is still available, through `PersistenceType::User`. The file format is specified, with a test vector, in `doc/persistence-log-format.md`.
- A persistence store that stops responding no longer stops the client silently: after `CreateOptions::persist_timeout` (30 seconds by default) the session ends with an error and reconnects, as it would for a broker that went quiet.
- **Inbound backpressure.** At most 1024 received messages wait for the application at a time. Beyond that the client stops reading the socket, so TCP flow control slows the broker down instead of the client buffering without limit, and a QoS 1/2 message is acknowledged only once it has been handed to the application rather than on arrival. Reading continues while one of the client's own operations is waiting for an acknowledgement, so a message callback that publishes and waits — a forwarder or bridge — cannot deadlock behind its own backlog. What it reads then is held for the application; QoS 1/2 messages held stay unacknowledged, so the broker's in-flight window bounds them, and QoS 0 messages are bounded by the new `CreateOptionsBuilder::max_held_qos0_messages()` (default 1024) and `max_held_qos0_bytes()` (default 16 MiB, topics and payloads), beyond which newly arrived QoS 0 messages are dropped with a warning, and the number dropped is logged when reading resumes; 0 means no limit. Connection events (`connected`, `disconnected`) are never held up by a slow message callback. Note that how deep a backlog survives is the broker's decision, not the client's: with Mosquitto's default `max_queued_messages` of 1000, a client that stops reading is sent about 2000 messages and the broker discards the rest.
- The in-flight window's occupancy is kept as a count instead of being recounted on every publish and acknowledgement, which made deep windows collapse: pipelined QoS 1 with 20 000 in flight went from 20K to about 475K messages per second on tokio.
- The library's own tokio runtime (used when the application has none) checks for socket readiness every couple of task polls while busy, instead of every 61. With its single worker kept busy by a heavy publishing load, acknowledgements could otherwise wait unseen for milliseconds: at 100K msg/s the 99th-percentile publish latency fell from 5.6 to 1.2 ms. `CreateOptionsBuilder::shared_runtime(2)` lowers it a little further, at the cost of a thread.
- `Token::wait()` and `wait_for()` sleep on a condition variable that completion signals, instead of running an executor and, for `wait_for()`, a timer thread. A synchronous `Client` call now costs the same context switches as a plain `wait()`, and pipelined publishing that waits on tokens got about 50% faster. The `futures-timer` dependency is gone.
- Completing a token signals the condition variable only when a thread is blocked on it, so the event loop no longer makes a `futex` system call for every QoS 0, pipelined or `.await`-ed token. Pipelined publishing got 30–49% faster on both backends, with about 25% less CPU per message. Waiting tasks are woken after the token's lock is released.
- Without a persistence store, no persistence work is done at all: no key strings, no extra encoding. With one, the PUBREL that replaces a PUBREC'd message is stored from the bytes already queued for sending, and an inbound QoS 2 payload is stored without being copied. `FilePersistence::remove` is one `unlink`, treating an already-missing file as removed.
- Under sustained load the event loop periodically yields to its executor, so one busy client can no longer starve the others sharing smol's executor thread (their keep-alives stopped).
- The final writes when a session ends — a zero-timeout `disconnect()`, the DISCONNECT sent after a protocol error, or the client being dropped — are bounded at about a second. A zero-timeout `disconnect()` used to make one unbounded write attempt.

### API

- `ClientPersistence` gained two methods, both with defaults, so existing implementations compile unchanged: `put_many`, which a store may implement to write a batch more cheaply than one entry at a time, and `is_blocking`, which tells the client whether the store needs a thread of its own. The default for `is_blocking` is `true`, the safe answer.
- New `CreateOptionsBuilder::persistence_durability`, taking the new `Durability` enum: how far the file store goes to keep a message before it is sent. `Durability::Buffered`, the default, is what the store has always done: an entry survives the process dying, but not the machine losing power. `Durability::Durable` flushes each batch to the disk first, so it survives a power loss too. The enum is `#[non_exhaustive]`, so more levels can be added later. `FilePersistence::with_durability` sets it on a store built by hand.
- New `LogPersistence`: the store behind `PersistenceType::File`; see Performance. It can also be built by hand, with `with_durability`, `with_initial_size` and `with_max_size`, and given to the client with `PersistenceType::User`.
- New `utils` feature, which builds `paho_dump_store`: a command-line tool that prints what a client's persistence log holds, with each entry's MQTT packet, and with `--all` every record written and where reading the log stopped.
- New `CreateOptionsBuilder::persist_timeout`: how long to wait for the store before giving up on the connection. Defaults to 30 seconds; zero means forever.
- **[Breaking]** **Connect options that choose no protocol version use the client's.** `ConnectOptions::new()`, `new_ws()`, and the builder's `new()` and `new_ws()` now leave the version unset, and a connect with them uses the client's: the version it was created with (`CreateOptions::mqtt_version`), or after a successful connect, that connection's. Before, they meant v5, so a client created for v3.1.1 and connected with them silently connected with v5. This is what v1.x did. `new_v3()`, `new_v5()`, and `with_mqtt_version()` still choose a version, and it becomes the client's once the connect succeeds. The field `ConnectOptions::mqtt_version` is an `Option<MqttVersion>`, and the getter `ConnectOptions::mqtt_version()` returns one, where v0.14 returned `MqttVersion`; `mqtt_version_raw()` returns 0 for no version, as v0.14 did. The options `AsyncClient::connect_options()` returns after a connect always name the version used. `ConnectOptions::check` applies the rules that depend on the version only when the options choose one; `connect()` applies them all.
- **Every options type has a public `check()`**, and so does `Message`, making the checks the client makes when it is given the options, with the same errors, so that an application or a configuration tool can test them beforehand. `CreateOptions::check` (the server URI, and file persistence needing a client ID; `AsyncClient::new` calls it), `TlsOptions::check` (formerly crate-private), `DisconnectOptions::check` (a reason code only a client may send, and properties a DISCONNECT may carry; `disconnect()` calls it), and `SubscribeOptions::check`, which always succeeds, since its rules depend on the connection and the topic filter, join `ConnectOptions::check`. That one now also checks the `server_uris`, which only `connect()` did; that each connect property is one a CONNECT may carry, as `DisconnectOptions::check` does for its packet; and the Will: a topic that is a valid topic name (not empty, no wildcards), and properties with valid values that a Will may carry (no Topic Alias or Subscription Identifier). Each of these used to pass the check and fail the connect token when the CONNECT wouldn't encode. A server URI's syntax is checked in a build with no runtime as well; only whether the build supports its transport needs one.
- `TopicFilter` implements `FromStr`, so `"a/+/c".parse::<TopicFilter>()` works alongside `TopicFilter::new` and the existing `TryFrom<&str>` and `TryFrom<String>`, and refuses an invalid filter as they do.

- `ConnectOptions::check` rejects a property set the specification does not allow — an out-of-range value, or a repeat of an identifier that may not repeat — instead of letting the connect token fail when the CONNECT is encoded. A configuration mistake is reported where the rest of them are.

- **The crate builds with `--no-default-features`.** Without a runtime backend there is no client — `AsyncClient`, `Client`, `Topic`, `SyncTopic`, `CreateOptionsBuilder::create_client` / `create_async_client` / `create_sync_client`, `TlsOptions::on_tls_error` and `TlsOptionsBuilder::error_callback` are gated on `any(feature = "tokio", feature = "smol")` — but everything that does not need one builds and is tested: the codec re-exports, `Message`, `Properties`, `TopicMatcher`, `TopicFilter`, `Token`, the response types, the options types and their builders, persistence, and `Error`. That is the build for a tool that handles MQTT data without connecting, or (with `serde`) a crate that reads and writes client configuration for an application that links the runtime itself. Previously this configuration failed with six errors about missing items in `crate::runtime`.
- **Exactly one runtime backend at a time.** Enabling both `tokio` and `smol` is a `compile_error!`, since an application could not then tell which runtime it was talking to. `tls`, `openssl` and `websocket` imply `tokio`; `smol-tls` and `smol-websocket` imply `smol`. One consequence for contributors: `cargo doc --all-features` and `cargo test --all-features` do not work at the workspace level — name a feature set instead.

- **`try_publish` hands the message back again.** A synchronous failure returns `Error::Publish`, which now carries the cause and the message: `Err(Error::Publish(cause, msg))` where `cause` is the `Disconnected` or `WrongMqttVersion` that would otherwise have been returned alone. The message comes back whole, including its `dup` flag and packet identifier. **[Breaking]** the variant is `Publish(Box<Error>, Box<Message>)`, where v0.14 had `Publish(i32, Message)`: the cause is an `Error` rather than a C return code, and both halves are boxed to keep `Error` cheap to return by value. `Display` still prints the cause. `publish()` fails its token with the cause alone, unchanged, since it has taken the message.
- **New `try_` calls on `AsyncClient`**, following the pattern of `try_publish`. Each returns a `Result` holding the usual token: a failure found before anything is sent comes back at once as the `Err`, and the token tracks the operation itself. The token-returning calls are now built on them and fail their tokens with the same errors as before.
  - `try_connect`, `try_reconnect` → `Result<ConnectToken>`: invalid connect options, or a server or proxy URI that can't be parsed.
  - `try_disconnect` → `Result<Token<()>>`: a v5 reason code or v5 properties on an earlier-version connection (`WrongMqttVersion`). A refused disconnect leaves the message stream open.
  - `try_subscribe`, `try_subscribe_with_options`, `try_subscribe_many`, `try_subscribe_many_same_qos`, `try_subscribe_many_with_options` → `Result<SubscribeToken>` / `Result<SubscribeManyToken>`: a topic filter that isn't valid (`BadTopicFilter`), a QoS that isn't valid, an empty list or mismatched slice lengths (`InvalidArgument`), or v5 options or properties on an earlier-version connection (`WrongMqttVersion`).
  - `try_unsubscribe`, `try_unsubscribe_with_options`, `try_unsubscribe_many`, `try_unsubscribe_many_with_options` → `Result<UnsubscribeToken>` / `Result<UnsubscribeManyToken>`: a topic filter that isn't valid (`BadTopicFilter`), an empty list (`InvalidArgument`), or v5 properties on an earlier-version connection (`WrongMqttVersion`).

  All of them also fail with `Disconnected` when the client's background session has shut down. A connect refused this way no longer changes the client's MQTT version; previously the version in the rejected options was kept even though the connect never happened.
- **`CreateOptionsBuilder::create_client()` returns an `AsyncClient`**, as in v0.14; `create_async_client()` does the same. The new `create_sync_client()` creates the blocking `Client`.
- **The v0.14 TLS names are kept as deprecated aliases**, so code written against them compiles with a warning naming the replacement: the types `SslOptions`, `SslOptionsBuilder` and `SslVersion` (now `TlsOptions`, `TlsOptionsBuilder` and `TlsVersion`), the version spellings `SslVersion::Tls_1_0` / `Tls_1_1` / `Tls_1_2` (now `Tls1_0` / `Tls1_1` / `Tls1_2`), `ConnectOptionsBuilder::ssl_options()` (now `tls_options()`), `TlsOptionsBuilder::ssl_version()` (now `version()`) and `ConnectOptions::has_ssl_options()` (now `has_tls_options()`). `Error::SslNotSupported` and `Error::MissingSslOptions` are renamed `TlsNotSupported` and `MissingTlsOptions` with no alias, since an enum variant cannot have one.
- **The v0.14 module paths still resolve.** `paho_mqtt::errors`, `client_persistence`, `ssl_options` and `server_response` re-export the modules that replaced them (`error`, `persistence`, `tls_options`, `responses`), and `paho_mqtt::types` and `paho_mqtt::reason_code` re-export the version, QoS and reason-code items now taken from the codec. They are hidden from the documentation; everything in them is also at the crate root, which is the path to use.
- **[Breaking]** The enums whose values are a byte convert from integers only with `TryFrom<u8>`: `QoS`, `MqttVersion`, `ReasonCode`, `PropertyId` (`PropertyCode`), `RetainHandling`, and the new `ConnectionState`. v0.14's wider conversions are gone: `PropertyCode: TryFrom<u32>` and `RetainHandling: TryFrom<i32>`, as well as the lossy, infallible `QoS: From<i32>` / `From<u32>`, `MqttVersion: From<u32>`, and `ReasonCode: From<u32>`, the last of which turned an unknown value into the catch-all `MqttppV3Code`, a variant also removed. An unsuffixed literal still works, as in `subscribe(topic, 1)` or `QoS::try_from(1)`; an `i32` or `u32` value has to be narrowed to a `u8` first.
- **`bytes` is re-exported.** `Bytes` is unavoidable in this crate's API — a `Message` payload is one — so `paho_mqtt::bytes` lets an application name the type without adding its own `bytes` dependency and risking a different version, as it already can for `async_channel` and `crossbeam_channel`.
- **Payload arguments take the new `IntoPayload` trait**, not `Into<Bytes>`. `Bytes` can only borrow a slice or string that is `'static`, so an `Into<Bytes>` bound rejected a byte-string literal (`b"data"`), a slice of a local buffer (`&buf[..]`) and a `&str` taken from an owned `String` — all of which v0.14's `Into<Vec<u8>>` accepted. `IntoPayload` takes those (copying), along with `Bytes`, `BytesMut`, `Vec<u8>`, `String`, `Box<[u8]>`, `[u8; N]` and `Cow` (moving). It also takes `&mut [u8; N]`, `VecDeque<u8>` (moving), `CString` (moving) and `&CStr`, the string types without their trailing NUL, so every standard-library type v0.14 accepted is covered. It applies to `Message::new`, `Message::new_retained`, `MessageBuilder::payload`, and the `Topic` / `SyncTopic` publish helpers. A caller passing a type of their own that implements `Into<Vec<u8>>` or `Into<Bytes>` now needs to convert it first, e.g. with `Vec::<u8>::from(value)`.
- **The subscribe-option shorthands are typed.** v0.14 converted a `bool` and tuples of them into `SubscribeOptions`, so `subscribe_with_options(topic, qos, true, None)` and `(true, false)` gave no hint of which option each `bool` set. These conversions are gone, as are the `bool` constants `SUBSCRIBE_LOCAL` and `SUBSCRIBE_NO_LOCAL`. Each option now has a type, and a value of it converts into `SubscribeOptions` with that one option set and the others at their defaults: the new `NoLocal`, with the constants `NO_LOCAL` and `LOCAL`; the new `RetainAsPublished`, whose constants `RETAIN_AS_PUBLISHED` and `NO_RETAIN_AS_PUBLISHED` were `bool`s in v0.14; and `RetainHandling`. `None` still means the default options, now through `From<Option<SubscribeOptions>>`. To set more than one option, use `SubscribeOptions::new`, which still takes `bool`s, or `SubscribeOptionsBuilder`.
- The options types (`CreateOptions`, `ConnectOptions`, `DisconnectOptions`, `SubscribeOptions`, `TlsOptions`) and the response types (`ConnectResponse`, `PublishResponse`, `SubscribeResponse`, `UnsubscribeResponse`) have public fields, which v0.14's did not, and are `#[non_exhaustive]`, so that a field added in a later release is not a breaking change. Outside the crate the fields can be read and set, but a value cannot be built with a struct literal, `..Default::default()` included: start from the builder, `Default`, or a response type's `new`, and set the fields.
- **[Breaking]** `TlsVersion` has a `Tls1_3` variant, which requires TLS 1.3 with both backends: a server offering only TLS 1.2 is refused. There was no way to require it. `TlsVersion` is now `#[non_exhaustive]`, so a `match` on it from outside the crate needs a wildcard arm, and a later TLS version can be added without a break. Its docs say what each backend already did: it sets the lowest version allowed, and the newest both ends support is negotiated.
- **[Breaking]** `Error` is `#[non_exhaustive]`. A `match` on it from outside the crate now needs a wildcard arm, so that a variant added in a later release is something an application absorbs rather than a build failure. Note that this release also drops 16 of v0.14's variants and adds six, so an exhaustive `match` needs revisiting once; `#[non_exhaustive]` is what keeps the next addition from being a break.
- **`stop_stream()` closes the streams and consumers, and leaves the callbacks alone.** It called `remove_callbacks()`, which cleared every callback slot, so stopping a message stream silently unregistered the `connected`, `connection_lost`, and `disconnected` handlers the application had installed, and they stopped firing with nothing said. Streams are no longer callbacks (see above), so `stop_stream()` now closes every channel from `get_stream()`, `get_event_stream()`, `start_consuming()`, and `start_consuming_events()`, and touches no callback. `remove_callbacks()` clears the callbacks, and closes no stream.
- **A callback may remove or replace itself.** Each callback is held in a slot with a generation counter that every set and removal bumps; the dispatcher takes the callback out to run it outside the lock — so it may call back into the client — and puts it back only if the slot is untouched. `remove_*_callback()` and `remove_callbacks()` therefore work from inside a callback, as does installing a replacement.
- `disconnect()` signals the end of the message stream by calling the message callback with `None`. That call no longer happens while holding the callback lock, where a callback that registered or removed anything deadlocked.

- **[Breaking]** `QOS_0`, `QOS_1`, `QOS_2` are `QoS` values rather than `i32`s. Code that passes them is unaffected (`Message::new(topic, payload, QOS_1)` still works). The `MQTT_VERSION_*` constants, `u32`s in v0.14, are removed: the `MqttVersion` variants name the versions, so `MQTT_VERSION_3_1` → `MqttVersion::V3_1`, `MQTT_VERSION_3_1_1` and `MQTT_VERSION_3` → `MqttVersion::V3_1_1`, `MQTT_VERSION_5` → `MqttVersion::V5`, and `MQTT_VERSION_DEFAULT` → `MqttVersion::default()` (v5; in v0.14 it meant "v3.1.1, falling back to v3.1"). Code that passed integer literals or variables must convert: `QoS::try_from(n)?`, `MqttVersion::try_from(n)?`, with `n` a `u8`. The lossy conversions that mapped invalid values to a default, `QoS: From<i32>` and `From<u32>` and `MqttVersion: From<u32>`, are removed.
- **[Breaking]** **The default QoS is 0.** `QoS::default()` is `QoS0`, where v0.14's was `AtLeastOnce` (1), so a `MessageBuilder` that never calls `.qos()` now publishes at most once instead of at least once. This is deliberate: 0 is the QoS the MQTT specification treats as the base case and the default across MQTT client libraries generally, and a type whose `Default` is not its zero value is a trap of its own. It is called out here because it is the one change in this release that **compiles cleanly and silently weakens a delivery guarantee** — nothing fails, messages are simply no longer acknowledged, persisted or re-sent. Audit any `MessageBuilder` chain that relied on the old default and add `.qos(QOS_1)`.
- The QoS parameters of `subscribe()`, `subscribe_with_options()`, `subscribe_many()`, `subscribe_many_same_qos()` and `subscribe_many_with_options()`, on `AsyncClient` and `Client`, take `TryInto<QoS>`. Plain integers are accepted again, as in v1 (`cli.subscribe("a/b", 1)`), alongside `QoS` values and the `QOS_*` constants; an out-of-range value fails the token with `Error::Protocol(BadQoS)` instead of being sent.
- **[Breaking]** `Properties`, `Property`, `PropertyId` (v0.14's `PropertyCode`, kept as an alias), `PropertyType`, `ReasonCode`, `QoS`, and `MqttVersion` now come from `paho-mqtt-codec` and are re-exported here; their APIs are documented in that crate. They are reachable at the same paths, but they are new types rather than the C wrappers, so code that touches them needs changes:
    - **`Property` is an enum with a variant per identifier**, carrying the value that identifier's wire type calls for: `Property::ContentType(s)`, `Property::TopicAlias(7)`. v0.14's opaque wrapper, with `Property::new(code, val) -> Result<Property>`, `property_code()`, `property_type()` and the `get_*` readers, is gone — as is the possibility of a value whose type does not match its identifier, which no longer compiles.
    - **`Properties::push` and the `push_*` family return `()`**, not `Result`. A value the specification does not allow marks the collection, and encoding it fails; `try_push` reports it at the call instead. Remove the `?` or `.unwrap()` from v0.14 call sites.
    - **Reads are by identifier**, through `get(id)` for the property itself or the typed accessors (`get_u16`, `get_str`, `get_binary`, `get_user`, and a pair per property such as `get_content_type`). v0.14's `get_val::<T>`, `get_int` and `Property::get::<T>` are gone.
    - **The `properties!` macro takes a list of properties**, `properties![Property::MessageExpiryInterval(60)]`, rather than `properties!{ code => value }`. The `Property::` prefix may be left off: `properties![MessageExpiryInterval(60), ContentType("application/json".into())]`.
    - **Every parameter that takes properties takes `Into<Properties>`**: `MessageBuilder::properties`, `ConnectOptionsBuilder::properties`, `DisconnectOptionsBuilder::properties`, `subscribe_with_options` / `subscribe_many_with_options`, and `unsubscribe_with_options` / `unsubscribe_many_with_options` (and their `try_` forms) on `AsyncClient` and `Client`, and the `Topic` methods. A `Properties` still works; so do `None`, `Some(props)`, a `PropertiesBuilder` without `finalize()`, and a `Vec`, array, or slice of `Property`: `msg_builder.properties([Property::MessageExpiryInterval(60)])`. Only an argument whose type was inferred from the old parameter, such as `Default::default()`, needs a type.
- `AsyncClient::disconnect` / `Client::disconnect` return `Error::WrongMqttVersion` when `DisconnectOptions` carry v5 properties on a v3 connection, as `connect`, `publish`, and `subscribe` already did for theirs.
- New `AsyncClient::state()` and `Client::state()`, returning a `ConnectionState`: `Disconnected`, `Connecting`, `Connected`, `Disconnecting`, `Retrying` (the connection was lost and automatic reconnect is waiting out its back-off) or `Reconnecting` (an automatic reconnect attempt is in progress). The state has already changed when the token of the operation that changed it resolves and when the callback announcing it runs, so a `disconnected` callback for a lost connection sees `Retrying` or `Disconnected`. `is_connected()` is `state() == Connected`. `ConnectionState` is `#[non_exhaustive]`.
- The library no longer returns `Error::General` or `Error::GeneralString`; each failure it reported that way now has its own variant, so an application can match on it rather than on a message:
    - **`Error::InvalidArgument(String)`** — an unparsable server or proxy URI (a proxy URI is now checked by `connect()` itself, rather than failing each WebSocket connection attempt, auto-reconnect's included), `subscribe_many` lists of different lengths, an empty list of topics to (un)subscribe, an out-of-range `RetainHandling`, and the `ConnectOptions` checks (retry intervals, invalid connect properties, an authentication method without a handler or the reverse).
    - **`Error::WebSocket(String)`** — a failed WebSocket upgrade, or a request that could not be built.
    - **`Error::Proxy(ProxyError)`** — the HTTP proxy refused the tunnel (`ProxyError::Refused`, with the HTTP status code and status line; `407` means credentials are needed or were rejected), closed the connection (`Closed`), sent data before the tunnel was open (`EarlyData`), or sent something other than a well-formed HTTP response (`OverlongResponse`, `NotUtf8`, `MalformedStatusLine`).
    - **`Error::ProtocolViolation(&'static str)`** — the server answered CONNECT with something other than CONNACK, or sent an AUTH the client did not expect.
    - A persistence store that stops responding ends the connection with `Error::Persistence` rather than a `GeneralString`.
    - `General` and `GeneralString` remain for application code with a failure of its own.
    - **[Breaking]** `Error::Failure` and `Error::Conversion`, which nothing returned, are removed, and so is `Error::BadProperty` from the unreleased v1.x API, where only `Properties::push_val` returned it (a value of the wrong type for the property). v2's `Property` variants carry typed values, so that mistake no longer compiles. Remove any `match` arm that names them.
- **[Breaking]** The `PERSISTENCE_SUCCESS` and `PERSISTENCE_ERROR` constants, the C library's return codes, are removed. A `ClientPersistence` implementation returns a `Result`, and nothing used them.
- **[Breaking]** Creating a client with file persistence (`PersistenceType::File` or `FilePath`) and an empty client ID fails with `Error::InvalidArgument`. v0.14 switched such a client to no persistence without saying so. The store is named after the client ID, and a client without one never resumes a session, so there is nothing to keep; every such client would also share one directory. A `User` store, or none, still works with an empty ID.
- New `Error::AlreadyConnected` and `Error::ConnectInProgress`. A `connect()` on a client that is already connected, or while another `connect()` is under way, fails with one of these instead of an `Error::General` string, so an application can match on it.
- `PersistenceType` can be created as a file path from an `OsString`, or from a reference to any string or path, including `&OsStr`, `&String`, and `&PathBuf`.
- New `AsyncClient::current_server_uri()` and `Client::current_server_uri()`: the URI of the server the client is connected to, or `None` when it is not connected. With a list of servers in `ConnectOptions` this is the one that accepted the connection, including after an automatic reconnect, and it is set by the time the connect token resolves or the connected callback runs. `server_uri()` still returns the URI the client was created with; its documentation now says so.
- `ConnectOptions::with_mqtt_version(ver)` builds options for the version asked for, the counterpart of `new_v3()` / `new_v5()` for a version held in a variable.
- `CreateOptionsBuilder::new_v5()` and `CreateOptions::new_v5(server_uri, client_id)` join their `new_v3()` counterparts, as the connect options have both. v5 is the default, so they name it rather than change anything.
- `ConnectOptionsBuilder`, `DisconnectOptionsBuilder`, and `MessageBuilder` have `insert_properties()`, which merges properties into those already set using the codec's new `Properties::insert()`: one allowed only once replaces any with the same identifier, in its place, and a user property is added. `properties()` still replaces the whole collection, as in v1.x, including what the named property setters set, so `insert_properties()` is the one to use after them.
- `TlsOptionsBuilder::alpn_protos` takes a slice of anything that is `AsRef<str>`, as `ConnectOptionsBuilder::server_uris` does, so a `Vec<String>` can be passed directly; v0.14 took only `&[&str]`. Every call that compiled before still does, but an empty literal, `alpn_protos(&[])`, now needs its type (`&[] as &[&str]`); an empty list is the default anyway.
- **Optional settings are `Option`s throughout.** `ConnectOptions::http_proxy` and `https_proxy` are now `Option<String>`, and `TlsOptions::trust_store`, `key_store`, `private_key`, and `ca_path` are `Option<PathBuf>` and `private_key_password` is `Option<String>`, as `user_name`, `password`, `will`, and `tls` already were; each is `None` when not set, where it was empty. The builders' setters and the v1.x getters are unchanged: a setter given an empty value sets `None`, as an empty one meant "not set" before, and `trust_store()`, `key_store()`, `private_key()`, and `ca_path()` return an empty path for `None`. `ConnectOptions::check` and `TlsOptions::check` refuse `Some` of an empty value with `Error::InvalidArgument`, so with the `serde` feature a configuration that gives one as `""` is reported rather than taken as unset; leave it out instead. The `Debug` output shows an unset proxy or password as `None`, and a set password as `Some(<redacted>)`.
- `ConnectResponse::mqtt_version` reports the negotiated protocol level (3, 4, or 5) rather than collapsing every v3 to 4.
- **New `serde` feature.** `Serialize`/`Deserialize` for `Message`, the four response types (`ConnectResponse`, `PublishResponse`, `SubscribeResponse`, `UnsubscribeResponse`), the options types (`CreateOptions`, `ConnectOptions`, `DisconnectOptions`, `SubscribeOptions`, `TlsOptions`, with `RuntimeMode`, `PersistenceType`, `RetainHandling` and `TlsVersion`), and the codec types this crate re-exports. v0.14 had no serialization support.
- Serialized options are configuration, so every field is optional on the way in and takes its default when absent: `TlsOptions` read from `{"trust_store": "/ca.crt"}` still verifies the broker, and `Message` named in a configuration file need only give the topic. Three things cannot be represented and are skipped, coming back absent: `ConnectOptions::auth_handler` and `TlsOptions::on_tls_error` (callbacks are code, not configuration) and `CreateOptions::user_data` (a `Box<dyn Any>`). Options that name an `AuthenticationMethod` therefore fail `ConnectOptions::check` until the handler is set again. `PersistenceType::User` is skipped as a variant: serializing one is an error rather than a silent downgrade to `None`, while `None`, `File` and `FilePath` round-trip.

### Development

- `paho-mqtt-codec` has Criterion benchmarks (`cargo bench -p paho-mqtt-codec`) and two `cargo-fuzz` targets; CI runs the benchmarks' compile and a short fuzz pass on every change, and builds the codec for a bare-metal `no_std` target.
- `bench/` holds the benchmark harness: a client driver and a null broker (`bench/mqttbench`), a script that runs a configuration matrix with the builds being compared interleaved (`matrix.sh`), and a summarizer (`summarize.py`). See `bench/README.md`.
- `buildtst.sh` mirrors the CI matrix (feature sets × stable/MSRV, clippy, docs, no_std, benches) with `--integration`, `--fuzz`, and `--bench` options.
- Integration tests run against a local Mosquitto on both runtimes, including WebSocket, Unix sockets, and v3.1. Behaviour a stock broker will not produce — a refused subscription, an imposed keep-alive, enhanced authentication, a session it declines to resume, a TLS certificate naming the wrong host, an HTTP proxy — is tested against scripted servers built on `paho-mqtt-codec` (`tests/common/`). The TLS tests generate their own certificates, so no broker TLS configuration is needed and none of the suite is `#[ignore]`d. `tests/broker/mosquitto.conf` configures a Mosquitto broker for the integration tests and the examples, and `tests/broker/make_certs.sh` makes the certificates for its TLS listeners, which the TLS examples now use by default, so no certificates are kept in the repository or copied from the Paho C library.
- `README.md` is rewritten for v2, and its code examples are compiled by `tests/readme.rs` so they cannot fall out of date.
- The smol backend's `cfg` gates are plain `#[cfg(feature = "smol")]`. They read `all(feature = "smol", not(feature = "tokio"))` while both backends could be enabled at once and tokio took precedence; with that combination now refused, the negation said nothing and invited the reader to wonder what it was for. Six sites, in `runtime/mod.rs`, `runtime/connection.rs` and `async_client.rs`. The gates that turn on `not(feature = ...)` for combinations still possible — rustls winning over OpenSSL, and the per-backend transport features — are unchanged.

## [v0.14.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.13.4..v0.14.0) - (2026-03-25)

- Support for Paho C v1.3.16
    - Improved performance and lower latency for connect and publish operations.
- Added synchronous (blocking) and async event streams.
    - All events from the client flow through the stream:
      Connect, Connection Lost, Disconnected, Incoming Message
- Typeof Variable Byte Integer is u32 (not i32)
- `PropertyType` enum now supports `Ord`, `PartialOrd`, and `Hash` traits
- Added a _tokio_ build feature for cargo, and a few tokio example apps.
  Enabling the feature simply builds the _tokio_ examples. (The library is still fully runtime agnostic).
- Removed _async-std_ from examples. Using _smol_ instead.
- Properties::byte_len and Properties::get_at no longer cast *const MQTTProperties to *mut before calling C functions that are correctly declared const in the bindings.
- [#244](https://github.com/eclipse-paho/paho.mqtt.rust/issues/244) Error handling for MQTT5 seems inconsistent
    - [#264](https://github.com/eclipse-paho/paho.mqtt.rust/pull/264) Fix async MQTT5 error handling
    - Proper handling of v5 failures w/ Reason Codes
    - **[Breaking]** Reason Code Error variant now contains Properties from ACK packet
    - **[Breaking]** ACKs with a single reason code error generate an Error result, instead of an Ok() with a possible error code in it.
        - Subscribe Many & Unsubscribe Many still return Ok, possibly with a combination of success and error reason codes
- Bumped MSRV to Rust v1.75
- Bumped paho-mqtt-sys to v0.11
- Various new clippy warnings fixed
- [#257](https://github.com/eclipse-paho/paho.mqtt.rust/pull/257) initialize mqtt version from create options instead of assuming
- [#261](https://github.com/eclipse-paho/paho.mqtt.rust/pull/261) Remove undefined property from Cargo.toml
-


## [v0.13.4](https://github.com/eclipse/paho.mqtt.rust/compare/v0.13.3..v0.13.4) - (2025-09-02)

- Fixed some elided lifetime warnings
- Bumped dependencies:
    - thiserror to v2.0
    - toml to v0.9
- [#227](https://github.com/eclipse-paho/paho.mqtt.rust/issues/227) Bump async-channel to v2
- [#248](https://github.com/eclipse-paho/paho.mqtt.rust/pull/248) Implement binary password support


## [v0.13.3](https://github.com/eclipse/paho.mqtt.rust/compare/v0.13.2..v0.13.3) - (2025-04-28)

- `TopicMatcher` implements `From(HashMap)` for the value type.
- [#243](https://github.com/eclipse-paho/paho.mqtt.rust/issues/243) `TopicMatcher` not matching parent when using '#' wildcard.


## [v0.13.2](https://github.com/eclipse/paho.mqtt.rust/compare/v0.13.1..v0.13.2) - (2025-03-27)

- Added some methods to `TopicFilter`:
    - Queries `has_wildcards()` and `num_fields()`.
    - TryFrom for `&str` and `String`


## [v0.13.1](https://github.com/eclipse/paho.mqtt.rust/compare/v0.13.0..v0.13.1) - (2025-02-19)

- [#240](https://github.com/eclipse-paho/paho.mqtt.rust/issues/240) `Display` trait for `MqttVersion` enumeration.
- [#241](https://github.com/eclipse-paho/paho.mqtt.rust/issues/241) Restored the ability to turn off the `ssl` feature.
- Bumped -sys to v0.10.1 to get Paho C v1.3.13


## [v0.13.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.12.5..v0.13.0) - (2025-01-21)

- Updated License to EPL-v2.0
- Bumped MSRV to Rust v1.73.0
- Bumped -sys to v0.10.0
    - Wrapping Paho C v1.3.14
        - Support for UNIX-domain sockets on local machine (*nix only)
    - `build.rs` builds optional UNIX sockets into Paho C on non-Windows systems (*nix)
- Reworked the Error type
    - Remove `Paho` and `PahoDescr` errors. De-nested them into the top-level.
    - Parsing the error messages from PahoDescr for new error types.
    - Removed Paho error constants. Now errors can be matched easily/directly.
- `Token` simplified to create an `Option<Result<ServerResponse>>` instead of individual components.
- Created new enumeration types:
    - `MqttVersion`
    - `ConnectReturnCode` (for MQTT v3.x)
    - `QoS`
- [#181](https://github.com/eclipse-paho/paho.mqtt.rust/pull/181) Updated README.md with explanation on how to build for apple m1/x86_64
- [#216](https://github.com/eclipse-paho/paho.mqtt.rust/issues/216) Deref QoS pointers for SubscribeMany and UnsubscribeMany in server response
- [#224](https://github.com/eclipse-paho/paho.mqtt.rust/pull/224) Fix QoS 0 and 1 conversion
- [#236](https://github.com/eclipse-paho/paho.mqtt.rust/pull/236) Make from_c_parts only visible inside crate


## [v0.12.5](https://github.com/eclipse/paho.mqtt.rust/compare/v0.12.4..v0.12.5) - (2024-05-25)

- Updated the License to EPL-v2.0
- Added some missing Eclipse Paho legal documents.
- Added `TopicMatcher::insert_many()`
- [#216](https://github.com/eclipse/paho.mqtt.rust/issues/216) Deref QoS pointers for SubscribeMany and UnsubscribeMany in server response
- [#215](https://github.com/eclipse/paho.mqtt.rust/issues/215) Now `subscribe_many()` returns an error if slices not the same length. Also added `subscribe_many_same_qos()` to the clients.


## [v0.12.4](https://github.com/eclipse/paho.mqtt.rust/compare/v0.12.3..v0.12.4) - 2024-05-19

- Fixes for topic matching:
    - `TopicMatcher`
        - Fixed a number of corner cases
        - Iterator optimized
        - Added `prune()` and `shrink_to_fit()`, and `get_key_value()`
    - `TopicFilter` fixed corner cases
    - Added stand-alone `topic_matches()` and `topic_matches_iter()` functions from [PR #228](https://github.com/eclipse/paho.mqtt.rust/pull/228)


## [v0.12.3](https://github.com/eclipse/paho.mqtt.rust/compare/v0.12.2..v0.12.3) - 2023-10-25

- The -sys crate now wraps Paho C v1.3.13, fixing several issues, including crashes on reconnect callbacks.
- Made the C logs less verbose
- [#203](https://github.com/eclipse/paho.mqtt.rust/pull/203) `AsyncClient::server_uri()` getter.
- [#202](https://github.com/eclipse/paho.mqtt.rust/pull/202) Fix disconnect timeout (from sec to ms)


## [v0.12.2](https://github.com/eclipse/paho.mqtt.rust/compare/v0.12.1..v0.12.2) - 2023-09-12

- [#209](https://github.com/eclipse/paho.mqtt.rust/issues/209) Added trace/log statements from the Paho C library to the Rust logs
- Minor cleanup of subscriber examples.


## [v0.12.1](https://github.com/eclipse/paho.mqtt.rust/compare/v0.12.0..v0.12.1) - 2023-03-20

- [#191](https://github.com/eclipse/paho.mqtt.rust/pull/191) AsyncClient::get_stream() support unbounded channel
- [#194](https://github.com/eclipse/paho.mqtt.rust/issues/194) Bumped bindgen to latest version, v0.64, in -sys crate
- [#193](https://github.com/eclipse/paho.mqtt.rust/issues/193) Consmer notification when brokercleanly disconnects


## [v0.12.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.11.1..v0.12.0) - 2023-01-09

- Updated to Rust Edition 2021 w/ MSRV 1.63.0
- Upgrade to Paho C v1.3.12
    - Fixes a performance issue, particularly for receiving messages.
    - New URI protocol schemes: "mqtt://" for TCP and "mqtts://" for encrypted SSL/TLS.
- [**Breaking**] Updated `CreateOptions` and `ConnectOptions` behavior:
    - The `CreateOptions` default is for a "universal" client that can connect using v3.x or v5. (This was previously specified as the v5 option).
        - Can use `CreateOptions::new_v3()` for a client that can only connect using v3.x
        - Defaults to no message persistence (i.e. persistence is opt-in).
    - The v3.x vs v5 division is made when connecting.
    - `ConnectOptions::new()` still defaults to v3.x
    - New constructors for specific protocol version, `ConnectOptions::new_v5()`, `new_ws()`, and `new_ws_v5()`, for v5, websocket,  and v5 over websockets, respectively.
    - Connect options default to clean session/state, as appropriate for the constructed protocol version.
    - You select the MQTT protocol version with one of the new constructors, and can not change it after creation. (No longer a set `mqtt_version()` function).
- `AsyncClient::mqtt_version()` now returns the version for the current connection - or the most recent successful connection. Removed `AsyncClient::current_mqtt_version()`.
- Updated `SubscribeOptions` to be more usable.
- Created a new [example](https://github.com/eclipse/paho.mqtt.rust/blob/develop/examples/async_subscribe_v5.rs) for MQTT v5 subscriptions with subscribe options.
- [#182](https://github.com/eclipse/paho.mqtt.rust/issues/182) Callback must now be `Send` since they will be called from another thread.
- [#172](https://github.com/eclipse/paho.mqtt.rust/issues/172) Linking to `User32` library on Windows to try to avoid build problems.
- [#170](https://github.com/eclipse/paho.mqtt.rust/issues/170) Updated the cmake crate dependency in -sys to 0.1.49 to support both older CMake (pre v3.12) and newer systems like VS 2022.
- [#156](https://github.com/eclipse/paho.mqtt.rust/issues/156) (continued) Added a mutable iterator to TopicMatcher, with functions `remove()`, `get_mut()`, and `matches_mut()`
- [#170](https://github.com/eclipse/paho.mqtt.rust/issues/170) Upgraded cmake crate to v0.1.48 to support building with Visual Studio 2022.
- [#166](https://github.com/eclipse/paho.mqtt.rust/issues/166) Fix topic matches with single-level wildcard.
- [#151](https://github.com/eclipse/paho.mqtt.rust/issues/151) Fixed wrong documentation of QoS 1
- [#57](https://github.com/eclipse/paho.mqtt.rust/issues/57) Updated this README with more help for musl builds.
- Fixed clippy warnings


## [v0.11.1](https://github.com/eclipse/paho.mqtt.rust/compare/v0.11.0..v0.11.1) - 2021-05-03

- [#156](https://github.com/eclipse/paho.mqtt.rust/issues/156) Improvements to `TopicMatcher`:
    - Doesn't require item type to implement `Default` trait
    - Match iterator returns key/value tuple (not just value).
- [#154](https://github.com/eclipse/paho.mqtt.rust/pull/154) Add public interface to retrieve `client_id`.


## [v0.11.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.10.0..v0.11.0) - 2021-04-16

- Updated to support Paho C v1.3.10
- New client functions to stop consuming/streaming and to remove callbacks.
- Started a README for the -sys crate.
- Fixed a bunch of lints. Clippy report is clean.
- [#152](https://github.com/eclipse/paho.mqtt.rust/issues/152) Consumer won't panic when the receiver drops.
- [#113](https://github.com/eclipse/paho.mqtt.rust/issues/113) Build now respects the OPENSSL_STATIC flag (if OPENSSL_DIR or other path flags set).
- [#145](https://github.com/eclipse/paho.mqtt.rust/issues/145) `impl From<Error> for io::Error` An MQTT error can be easily converted back to an I/O error.

## [v0.10.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.9.1..v0.10.0) - 2021-01-25

- Updated to support Paho C v1.3.9
- Switched consumers/streams to use crossbeam channels and async_channel's, respectively.
- Added a `TopicFilter` type to match topics against an individual filter (typically containing wildcards).
- Added a `TopicMatcher` collection to iterate through a set of matching topic filters, such as to match callbacks to specific filters.
- _Finally_ ran `rustfmt` on source files.
- Fixed MQTT v5 topic alias support.
- [#118](https://github.com/eclipse/paho.mqtt.rust/issues/118) Added `CreateOptionsBuilder::send_while_disconnected(bool)` and detached the behavior somewhat from `max_buffered_messages()`. Now, setting the buffer size to a non-zero value will _not_ enable off-line buffering.
- [#120](https://github.com/eclipse/paho.mqtt.rust/issues/120), [#121](https://github.com/eclipse/paho.mqtt.rust/pull/121) Fixed `subscribe_many_with_options()` outbound opts.
- [#122](https://github.com/eclipse/paho.mqtt.rust/pull/122) Some _clippy_-recommended fixes
- [#139](https://github.com/eclipse/paho.mqtt.rust/issues/139) Added a `SyncClient` struct for repeated publishing to the synchronous client.
- [#140](https://github.com/eclipse/paho.mqtt.rust/issues/140) The MQTT protocol version used to create the client is now the default for connecting.

## [v0.9.1](https://github.com/eclipse/paho.mqtt.rust/compare/v0.9.0..v0.9.1) - 2021-01-01

- [#101](https://github.com/eclipse/paho.mqtt.rust/issues/101) `Token::try_wait()` to check for the result of a `Token` without blocking.
- [#101](https://github.com/eclipse/paho.mqtt.rust/issues/101) A `try_publish()` function for the `AsyncClient` and `Topic` which return a synchronous result that the message was created and queued for transmission successfully.
- [#28](https://github.com/eclipse/paho.mqtt.rust/issues/28) Some instructions for using the "cross" tool for cross-compiling.


## [v0.9.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.8.0..v0.9.0) - 2020-12-29

- Websocket HTTP/HTTPS proxy support
- Added missing MQTT v5 support:
    - Subscribe and Unsubscribe can now have v5 properties, thus enabling Subscription Identifiers.
- [Breaking] Persistence defaults to `None` if no Client ID specified in creation.
- Ability to specify a path when using File persistence
- Updated bindings to Paho C v1.3.8
- Ability to start publishing (queuing) messages before fir first successful connection.
- New offline buffering options:
    - Ability to start publishing (queuing) messages before first successful connection.
    - Option to delete the oldest messages first from the queue when it fills up.
- New persistence options:
    - The option to not restore messages from persistence on startup (fresh restart).
    - The option to not persist QoS 0 messages.
-
- [#110] Update to `futures-timer` v3.0
- [#95] Added Send bounds to `ClientPersistence`
- [#92] Vendored SSL with _openssl-sys_ crate (optional)
- New example apps:
    - _sync_consume_v5.rs_ - An MQTT v5 consumer that uses Subscription ID's to handle incoming messages.
    - _ws_publish.rs_ - Simple websocket example with optional proxy.


## [v0.8.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.7.1..v0.8.0) - 2020-11-20

- Upgraded Tokens to implement Futures 0.3. (async/await compatible!)
- Error type based on _thiserror_
- Added some missing/forgotten MQTT v5 support:
    - Connect and Will properties in connect options
    - Reason code and properties in disconnect options
- Ability to set additional HTTP headers in a Websocket opening handshake.
- Added MQTT v5 topic alias capability with an example.
- Examples using async/await
- Removed old asynchronous (futures 0.1-style) examples
- Message and option structs were reimplemented internally with pinned inner data structs.
- Removed `AsyncClientBuilder`. Use `CreateClientBuilder` instead, possibly with new `create_client()` function.
- `SslOptions` using `Path` and `PathBuf` for file names in the API instead of `String`.
- The reason code returned from the server moved into the `ServerResponse` struct.
- Added `ConnectResponse` as a struct instead of a tuple for the data returned in CONNACK.
- Upgraded crate to 2018 Edition

## [v0.7.1](https://github.com/eclipse/paho.mqtt.rust/compare/v0.7..v0.7.1) - 2020-04-28

It turned out that the update to the -sys crate in v0.7 was a breaking change. This just bumps the version numbers to indicate that, so as not to break v0.6 builds via crates.io

## [v0.7](https://github.com/eclipse/paho.mqtt.rust/compare/v0.6..v0.7) - 2020-04-27

Version 0.7 brings full support for MQTT v5, including:

- Ability to create an MQTT v5 client and request a v5 connection to the server.
- MQTT v5 `Properties` (for connect, publish, incoming messages, etc)
- `ReasonCode` and better error notifications.
- [Breaking] Restored the single `Token` type, getting rid of separate implementations of `ConnectToken`, `SubscribeToken`, etc.
- Subscribe options, such as "No Local," etc.
- `Topic` objects can now be used to subscribe.
- New callback `on_disconnect()` for when the client receives a disconnect packet from the server, complete with a reason code and properties.
- Example for a simple chat application _(mqttrs_chat)_ using the v5 "No Local" subscription option. The publisher does not get their own messages echoed back to them.
 - Examples for RPC using v5 _Properties_ for _ResponseTopic_ and _CorrelationData:_
     - A math RPC service/server _(rpc_math_srvr)_ that performs basic operations on a list of numbers.
     - A math RPC client  _(rpc_math_cli)_ that can send requests.

Also:

- Fix for #48: Sends a _None_ (and exits consumer) on manual disconnect.
- Fix for #49: Supporting `on_connect()` callback.
- Fix for #51: Segfault on `subscribe_many()` with a single topic.
- The build now uses the environment variable `OPENSSL_ROOT_DIR` to help find the SSL libraries in a non-standard install directory.

Note that v0.7 still targets Futures v0.1 and Rust Edition 2015. Support for async/await, and std Future (0.3) will be coming shortly in v0.8.


## [v0.6](https://github.com/eclipse/paho.mqtt.rust/compare/v0.5..v0.6) - 2019-10-12

The v0.6 release added support for Futures and cleaned up the internal implementation of the library.

- **Futures support:**
    - Compatible with the [Rust Futures](https://docs.rs/futures/0.1.25/futures/) library v0.1
    - Now depends on the crates "futures" (v0.1) and "futures-timer" (v0.1).
    - The `Token` objects, which are returned by asynchronous calls, now implements the `Futures` trait, which is _mostly_ compatible with the previous implementation.
    - Incoming messages can be obtained through a `Stream` from the client, implemented with a futures channel.
    - New examples of a publisher and subscriber implemented with futures.

- **Server Responses**
    - There are now several different types of tokens corresponding to different requests for which the server can return a response: _ConnectToken_, _DeliveryToken_, _SubscribeToken_, etc.
    - Tokens now track the type of request and get the server response upon completion. This is the Futures _Item_ type for the token.
    - In particular this is useful for connecting subscribers. The app can now determine if a persistent session is already present, and only needs to subscribe if not.

- **Send and Sync Traits**
    - The clients are now marked as _Send_ and _Sync_
    - The _Token_ types are _Send_
    - Most of the option types are _Send_ and _Sync_
    - _AsyncClient_ and _Token_ objects are now just _Arc_ wrappers around inner structs making it easy to clone and pass references around.

- **Internal Cleanup**
    - Updated to wrap Paho C v1.3.1 which has a number of important bug fixes.
    - Moved `Tokens` into their own source file.
    - Consolidated persistence internals into `UserPersistence` struct.
    - Created a new `ResponseOptions` struct to manage the details of the C `MQTTAsync_responseOptions` objects.
    - Cleanup of the `AsyncClient` implementation.
    - A bad reconnect bug is fixed (Issue #33)


## [v0.5](https://github.com/eclipse/paho.mqtt.rust/compare/v0.4..v0.5) - 2018-12-15

### Added

- WebSocket support (free with Paho C 1.3.0 update).
- Example apps can take server URI's from the command line.

### Changed

- Updated the library to bundle and use Paho C v1.3.0


