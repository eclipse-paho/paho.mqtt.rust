# Eclipse Paho MQTT Rust Client Library

[![docs.rs](https://docs.rs/paho-mqtt/badge.svg)](https://docs.rs/paho-mqtt) [![crates.io](https://img.shields.io/crates/d/paho-mqtt?label=crates.io%20downloads)](https://crates.io/crates/paho-mqtt) [![GitHub contributors](https://img.shields.io/github/contributors/eclipse/paho.mqtt.rust?label=GitHub%20contributors)](https://github.com/eclipse/paho.mqtt.rust)

The [Eclipse Paho](http://eclipse.org/paho) MQTT client library for the Rust language, for memory-managed operating systems such as Linux, macOS, and Windows.

**Version 2.0 is a pure-Rust rewrite.** The library no longer wraps the Paho C library: it implements MQTT itself, so building it needs no C compiler, no CMake, and no OpenSSL development package — just Cargo. The public API is kept as close to v1.x as the rewrite allows; see [Migrating from v1.x](#migrating-from-v1x) for what changed.

> Version 1.x remains available and is documented on the `master` branch. It wraps the Paho C library and is a different crate lineage from what follows here.

## Features

- MQTT v5, v3.1.1, and v3.1, selectable per client
- QoS 0, 1, and 2, with full session state and re-delivery
- Transports: TCP, TLS, WebSocket, secure WebSocket, Unix-domain sockets, and tunnelling through an HTTP proxy
- Two runtimes to choose from: [tokio](https://tokio.rs) (default) or [smol](https://github.com/smol-rs/smol) — with the same public API either way
- Three ways to use it: `async`/`.await`, the token/wait style, or a fully blocking client
- Last Will and Testament, retained messages, automatic reconnect, offline buffering, and a high-availability server list
- MQTT v5 throughout: properties, reason codes, topic aliases, subscription options, shared subscriptions, and enhanced authentication (AUTH)
- Message persistence: built-in file or in-memory stores, or your own through the `ClientPersistence` trait

## Quick Start

Add the crate to your `Cargo.toml`:

```toml
[dependencies]
paho-mqtt = "2.0"
```

### Asynchronous

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

#[tokio::main]
async fn main() -> mqtt::Result<()> {
    let mut cli = mqtt::AsyncClient::new("mqtt://localhost:1883")?;

    // Take the message stream before connecting, so nothing is missed.
    let strm = cli.get_stream(25);

    let conn_opts = mqtt::ConnectOptionsBuilder::new()
        .keep_alive_interval(Duration::from_secs(20))
        .clean_start(true)
        .finalize();

    cli.connect(conn_opts).await?;
    cli.subscribe("test/#", mqtt::QOS_1).await?;

    cli.publish(mqtt::Message::new("test/hello", "Hello world!", mqtt::QOS_1))
        .await?;

    // `None` arrives if the connection drops; the client reconnects if
    // configured to, and the stream continues.
    while let Ok(Some(msg)) = strm.recv().await {
        println!("{}: {}", msg.topic(), msg.payload_str_lossy());
    }

    cli.disconnect(None).await?;
    Ok(())
}
```

### Blocking

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new("mqtt://localhost:1883")?;

    cli.connect(None)?;
    cli.publish(mqtt::Message::new("test/hello", "Hello world!", mqtt::QOS_1))?;
    cli.disconnect(None)?;
    Ok(())
}
```

`Client` runs the protocol on the library's own runtime, so its calls can block the caller safely. Inside async code, prefer `AsyncClient`.

### Tokens

Every `AsyncClient` operation returns a `Token<T>`, which is a `Future` that has **already started** — the operation is under way whether or not you `.await` it. The same token can be awaited, waited on synchronously, or polled:

```rust
let tok = cli.publish(msg);   // already on its way
// ... do something else ...
tok.wait()?;                  // or: tok.await?;  or: tok.try_wait()
```

## Transports

The URI scheme selects the transport:

| Scheme | Transport | Needs feature |
|---|---|---|
| `mqtt://`, `tcp://` | TCP (default port 1883) | — |
| `mqtts://`, `ssl://`, `tls://` | TLS (default port 8883) | `tls` or `openssl` (`smol-tls`) |
| `ws://` | WebSocket | `websocket` (`smol-websocket`) |
| `wss://` | WebSocket over TLS | `websocket` + `tls`/`openssl` (`smol-websocket` + `smol-tls`) |
| `unix://` | Unix-domain socket (\*nix only) | — |

A URI naming a transport the build does not support is refused when connecting, rather than quietly falling back to a different one.

`ws://` and `wss://` can be tunnelled through an HTTP proxy with `ConnectOptionsBuilder::http_proxy` / `https_proxy`, which accept `http://proxy:3128` or `http://user:pass@proxy:3128`; without a port, a proxy is on port 8080, as in v1.x.

## Build Features

Default: `tokio`, `aws-lc`. [doc/build_features.md](doc/build_features.md) describes every feature, the combinations that do not build, and the choice of crypto provider in more detail.

### Tokio backend (default)

| Feature | Description |
|---|---|
| `tokio` *(default)* | Tokio-based internal async runtime |
| `tls` | TLS via [rustls](https://docs.rs/rustls); implies `tokio` |
| `encrypted-keys` | Password-protected (encrypted PKCS#8) client keys with rustls; for `tls` here and `smol-tls` below. OpenSSL reads them without it |
| `openssl` | TLS via the system OpenSSL; implies `tokio` |
| `openssl-vendored` | As `openssl`, but builds OpenSSL from source; implies `openssl` |
| `websocket` | WebSocket transport; implies `tokio` |
| `serde` | `Serialize`/`Deserialize` for `Message`, the response types, the options types, and the codec's data types (properties, reason codes, QoS, versions) |

Exactly one backend at a time: enabling both `tokio` and `smol` is a compile error, since an application could not tell which runtime it was talking to.

With `--no-default-features` there is no backend and so no client: `AsyncClient`, `Client`, `Topic` and `SyncTopic` are absent, along with `CreateOptionsBuilder::create_async_client`. Everything that does not need a client remains — the codec types, `Message`, `Properties`, `TopicMatcher`, `TopicFilter`, `Token`, the response and options types, persistence and `Error` — which is the build for a tool that handles MQTT data without connecting, or a crate that reads and writes client configuration for an application that links the runtime itself.

### Smol backend

| Feature | Description |
|---|---|
| `smol` | Smol-based internal async runtime |
| `smol-tls` | TLS via rustls; implies `smol` |
| `smol-websocket` | WebSocket transport; implies `smol` |

Select the smol backend by turning the default off, which also turns off the default crypto provider, so name one:

```toml
paho-mqtt = { version = "2.0", default-features = false, features = ["smol", "smol-tls", "aws-lc"] }
```

OpenSSL is tokio-only; use `smol-tls` for TLS with smol.

### Crypto provider for rustls

`tls` and `smol-tls` (and `wss://` over them) need one of these. They do nothing in a build without rustls.

| Feature | Description |
|---|---|
| `aws-lc` *(default)* | [aws-lc-rs](https://docs.rs/aws-lc-rs), rustls's own default |
| `ring` | [ring](https://docs.rs/ring), which cross-builds to more targets with only a C compiler |
| `fips` | aws-lc-rs built with its FIPS-validated module; needs CMake and Go to build, and is Linux-tested |

Using `ring` in place of the default needs the defaults turned off, or aws-lc-rs is still built (though `ring` is the one used):

```toml
paho-mqtt = { version = "2.0", default-features = false, features = ["tokio", "tls", "ring"] }
```

A rustls feature with no provider is a compile error, as is `fips` with `ring`, and `fips` without `tls` or `smol-tls`.

### Fully Static Builds with _musl_

Rust's `*-linux-musl` targets link everything statically, giving a single executable with no shared-library dependencies, which runs on any Linux of that architecture and in a `FROM scratch` container. Use rustls for TLS in such a build: it needs only a C compiler that targets musl, and it finds the system's CA certificates as a dynamically linked build does. On Debian and Ubuntu, `musl-tools` provides the compiler:

```bash
rustup target add x86_64-unknown-linux-musl
sudo apt install musl-tools

# rustls with aws-lc-rs, the default provider
cargo build --release --target x86_64-unknown-linux-musl --features tls

# rustls with ring, for the smallest binary
cargo build --release --target x86_64-unknown-linux-musl --no-default-features --features tokio,tls,ring
```

A container built `FROM scratch` has no CA certificates of its own, so copy a bundle into the image, or trust only your own CA with `TlsOptionsBuilder::trust_store` and `disable_default_trust_store(true)`.

For static builds with `fips` or OpenSSL (`openssl-vendored`), and for other architectures, see [Static Builds With musl](doc/build_features.md#static-builds-with-musl) in `doc/build_features.md`.

## Runtimes

The library runs the MQTT protocol on an internal async task, and `CreateOptions::runtime_mode` decides where that task lives:

- **`Auto`** *(default)* — inside an async context, borrow the caller's runtime; outside one, use a process-wide runtime the library creates and shares.
- **`Shared(n)`** — always the library's own runtime, with `n` worker threads. One worker suits most applications; two can lower tail latency under a sustained heavy publishing load, at the cost of a thread and some CPU.
- **`ApplicationRuntime`** — borrow the caller's runtime, and fail loudly if there is none. (Tokio only; smol has no ambient executor to borrow.)

No public API takes or returns an `async fn`, and tokens are plain futures, so the crate works with any executor regardless of which backend drives its I/O.

One caveat worth knowing: with `Auto` inside an application runtime, *blocking* on a token from that same runtime can stall the thread the protocol needs. Inside async code, `.await` the token. `Client`, whose whole API blocks, avoids the question by using the library's own runtime.

## TLS

TLS is provided by [rustls](https://docs.rs/rustls) by default, with its cryptography from aws-lc-rs or ring (see [the crypto provider features](#crypto-provider-for-rustls)). Both build their C and assembly sources with the C compiler Cargo finds; there are no system libraries to install:

```rust
let tls = mqtt::TlsOptionsBuilder::new()
    .trust_store("/path/to/ca.crt")
    .finalize();

let conn_opts = mqtt::ConnectOptionsBuilder::new()
    .tls_options(tls)
    .finalize();
```

`TlsOptions` covers the trust store (a file or a directory of PEMs), client certificates for mutual TLS, ALPN protocols, the cipher-suite list, and the minimum protocol version. Two switches control verification, and they are independent:

- `enable_server_cert_auth` — whether the certificate chain is verified at all. Leave it on.
- `verify` — whether the certificate must name the host you connected to. Turning it off keeps the chain check and waives only the identity check, for a broker reached by IP address or through a tunnel.

The `openssl` feature swaps in the system OpenSSL with the same `TlsOptions` API. It exists for environments that require an organisation-supplied TLS stack, or OpenSSL 3's own FIPS provider, which is configured in OpenSSL rather than in this crate. For a FIPS build with rustls, use the `fips` feature. Password-protected private keys work with both: OpenSSL reads every format it knows. rustls needs the opt-in `encrypted-keys` feature, which decrypts the key with the RustCrypto `pkcs8` crate — crypto code outside the TLS crypto provider, so leave it off where only validated crypto may run. It takes encrypted PKCS#8 (`ENCRYPTED PRIVATE KEY`, PBES2 with AES-CBC or 3DES-CBC) but not the legacy `Proc-Type: 4,ENCRYPTED` keys, which `openssl pkcs8 -topk8 -v2 aes-256-cbc` converts. Without the feature, rustls refuses an encrypted key with an error that names it.

## MQTT v5

Version 5 is the default protocol level. Properties travel on every packet that allows them:

```rust
let mut props = mqtt::Properties::new();
props.push(mqtt::Property::SessionExpiryInterval(3600));

let conn_opts = mqtt::ConnectOptionsBuilder::new_v5()
    .clean_start(false)
    .properties(props)
    .finalize();
```

The client honours what the broker says in its CONNACK — Receive Maximum, Server Keep Alive, Assigned Client Identifier, Maximum Packet Size, and Topic Alias Maximum — and `ConnectResponse` exposes all of it. Enhanced authentication is supported through `ConnectOptionsBuilder::auth_handler`; see the `paho_mqtt::auth` module.

To connect with an older protocol level, use `ConnectOptionsBuilder::new_v3()` or set `mqtt_version` explicitly.

## Persistence

By default the client keeps in-flight QoS 1 and QoS 2 messages in memory only. A persistence store keeps them across a crash or restart; the file store needs a client ID, which names its directory:

```rust
let cli = mqtt::CreateOptionsBuilder::new()
    .server_uri("mqtt://localhost:1883")
    .client_id("my-client")
    .persistence(mqtt::PersistenceType::File)   // or FilePath, MemPersistence, None
    .create_async_client()?;
```

A custom store — a database, a key/value service, an embedded flash region — implements the `ClientPersistence` trait and is passed to `CreateOptionsBuilder::user_persistence`.

In-flight messages survive a dropped connection whether or not a store is configured: the client carries them across the reconnect and re-sends them when the broker resumes the session. Persistence is what carries them across a *process*.

Whether the broker keeps the session itself, with its subscriptions and the messages queued for the client while it is away, is decided by the connect options: clean session on MQTT v3, and clean start with the session expiry interval on MQTT v5. [doc/persistent-server-sessions.md](doc/persistent-server-sessions.md) explains them, and [doc/persistence.md](doc/persistence.md) covers the client's stores and offline buffering.

## Minimum Supported Rust Version (MSRV)

**Rust 1.89.0**, Edition 2024. Older compilers may work but are not tested.

## Repository Layout

Two crates live here, released independently:

| Crate | What it is |
|---|---|
| `paho-mqtt` (root) | The client library — this README |
| [`paho-mqtt-codec`](paho-mqtt-codec/) | The MQTT packet encoder/decoder: `no_std`, no I/O, usable by any client, broker, or tool |

`paho-mqtt-sys`, the unsafe bindings to the Paho **C** library that v1.x is built on, is not part of version 2. It is still maintained for v1.x users, on the v0.14 and v1.x branches.

## Migrating from v1.x

Most application code needs little or no change. The client types, builders, tokens, and callbacks keep their shapes. What to look out for:

**Build changes**

- The `bundled`, `build_bindgen`, `ssl`, and `vendored-ssl` features are gone, along with the C toolchain they needed. TLS is now `tls` (rustls) or `openssl`.
- MSRV is 1.89 and the edition is 2024.

**API changes**

- `QOS_0`/`QOS_1`/`QOS_2` are `QoS` values rather than integers, so code passing them is unaffected. The `MQTT_VERSION_*` constants are gone: name the version with its `MqttVersion` variant, such as `MqttVersion::V5` or `MqttVersion::V3_1_1`. Code passing integers needs `QoS::try_from(n)?` or `MqttVersion::try_from(n)?`, with `n` a `u8`. The old lossy conversions, which turned an invalid number into a default, are gone.
- `Properties`, `Property`, `PropertyId`, `PropertyType`, `ReasonCode`, `QoS`, and `MqttVersion` are re-exported from `paho-mqtt-codec` and documented there.
- Per-operation success/failure callbacks are removed. Await the token, or use the connection-state callbacks and the event stream.
- An acknowledgement carrying an error reason code now fails the operation's token with `Error::ReasonCode`, for `publish`, `subscribe`, and `unsubscribe`. The `*_many` calls still return `Ok` with one code per topic, since they can succeed partially.
- `client_id()` returns `String` rather than `&str`, so it can report a broker-assigned identifier.
- `Error::Publish` holds a `Box<Message>`.
- **Streams and callbacks no longer displace each other.** In v1.x a stream was a callback underneath, so `get_stream()` and `set_message_callback()` cancelled one another and `remove_callbacks()` closed the streams. Now the runtime feeds the streams itself and the callbacks are yours alone: every stream, every consumer and the callback receive each message, and several streams can be live at once. Code that relied on one closing another must close it explicitly, with `stop_stream()` or by dropping the receiver.
- **A full bounded stream applies backpressure instead of dropping.** `get_stream(Some(n))` used to discard messages when the application fell behind; now the client stops reading from the broker until there is room. An unbounded stream behaves as before. A consumer that wants newest-wins behaviour can register a message callback that tries its own channel and drops when it is full.

The `[Breaking]` entries in the [CHANGELOG](CHANGELOG.md) list these in full.

## Logging

The library logs through the [`log`](https://docs.rs/log) crate under the target `paho_mqtt`. The examples use `env_logger`, configured by the `RUST_LOG` environment variable:

```
$ RUST_LOG=debug cargo run --example async_publish
DEBUG paho_mqtt::async_client > Create options: CreateOptions { ... }
DEBUG paho_mqtt::async_client > Connecting with opts: ...
```

Since the protocol is implemented in Rust, everything on the wire is visible at `trace` level — there is no separate C-library trace to enable.

## Examples

The `examples/` directory has small programs for most of what the library does: `async_publish`, `async_subscribe`, `sync_publish`, `sync_consume`, `topic_publish`, `topic_alias_publish`, `ws_publish`, `tls_publish`, `fips_publish` (built only with the `fips` feature), `async_persist_publish`, a request/response pair in `rpc_math_cli`/`rpc_math_srvr`, and runtime-specific variants prefixed `tokio_` and `smol_`. They connect to a broker on localhost; see [Test Broker and Certificates](#test-broker-and-certificates) to run one.

```
$ cargo run --example async_subscribe
$ cargo run --no-default-features --features smol --example smol_publish
```

## Developing the Crate

```bash
cargo build                                            # build
cargo test                                             # unit tests (no broker needed)
cargo fmt --all                                        # format (stable toolchain)
cargo clippy --no-deps --all-targets -- -D warnings    # lints
cargo doc --no-deps                                    # docs
```

`./buildtst.sh` runs what CI runs: the feature matrix on stable and the MSRV, clippy, docs, the codec's `no_std` build, and the benchmark compile. Add `--integration`, `--fuzz`, or `--bench` for the slower checks.

The integration tests need the test broker described below, running on localhost:

```bash
cargo test --test integration --features tls,websocket
```

Tests that need behaviour a stock broker will not produce — a refused subscription, an imposed keep-alive, enhanced authentication, a session the broker declines to resume, a TLS certificate naming the wrong host, an HTTP proxy — run against scripted servers built on `paho-mqtt-codec` (see `tests/common/`). The TLS tests generate their own certificates, so they need no broker configuration.

### Test Broker and Certificates

The integration tests and the examples run against a local Mosquitto broker configured by `tests/broker/mosquitto.conf`. Its TLS listeners need certificates, which `tests/broker/make_certs.sh` makes, so no certificates or keys are kept in the repository. From the repository root:

```bash
tests/broker/make_certs.sh                # once; needs the openssl command
mosquitto -c tests/broker/mosquitto.conf
```

The script writes a test CA, a server certificate for `localhost`, `127.0.0.1`, and `::1`, and a client certificate to `tests/broker/certs/`, which git ignores. The keys are ECDSA P-256 signed with SHA-256, which every TLS backend accepts, including the FIPS module. It leaves existing certificates alone; pass `--force` to make new ones. Mosquitto must be started from the repository root, since the config names the certificate files relative to it.

| Port | Transport | Used by |
|---|---|---|
| 1883 | TCP | integration tests, most examples |
| `/tmp/mosquitto.sock` | Unix-domain socket | integration tests |
| 9001 | WebSocket | integration tests, `ws_publish` |
| 8883 | TLS | `fips_publish` |
| 8884 | TLS, client certificate required | `tls_publish` |
| 9002 | WebSocket over TLS | `wss://` connections |

The TLS examples trust `tests/broker/certs/ca.crt`, and `tls_publish` presents `tests/broker/certs/client.pem`, so run them from the repository root:

```bash
cargo run --features tls --example tls_publish
cargo run --features tls,fips --example fips_publish
```

The broker lets any client in, so don't expose it to a network you don't trust.

## External Libraries and Utilities

### Redis Persistence

The `mqtt-redis` crate uses Redis as a persistence store, and is a worked example of implementing `ClientPersistence`:

https://github.com/fpagliughi/mqtt.rust.redis

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Bugs and feature requests go to [GitHub Issues](https://github.com/eclipse/paho.mqtt.rust/issues).
