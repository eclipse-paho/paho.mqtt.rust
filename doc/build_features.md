# Cargo Build Features

This document describes every Cargo feature of the Paho MQTT Rust client (`paho-mqtt`): what each one turns on, which ones go together, which combinations are refused, and what to name for common builds. It also covers the features of the codec crate, `paho-mqtt-codec`, which the client re-exports.

## Contents

- [Summary](#summary)
- [Features at a Glance](#features-at-a-glance)
- [The Runtime Backend](#the-runtime-backend)
- [TLS](#tls)
- [The Crypto Provider for rustls](#the-crypto-provider-for-rustls)
- [WebSocket](#websocket)
- [Serialization](#serialization)
- [Command-Line Tools](#command-line-tools)
- [The Internal `_runtime` Feature](#the-internal-_runtime-feature)
- [Combinations That Do Not Build](#combinations-that-do-not-build)
- [Transports a Build Does Not Include](#transports-a-build-does-not-include)
- [What Needs No Feature](#what-needs-no-feature)
- [Static Builds With musl](#static-builds-with-musl)
- [The Codec Crate's Features](#the-codec-crates-features)
- [Examples and Tests](#examples-and-tests)
- [Differences From v1.x](#differences-from-v1x)

## Summary

The default features are `tokio` and `aws-lc`: the tokio runtime, and aws-lc-rs as the crypto library for TLS if TLS is turned on. TLS itself is not on by default.

Common builds:

```toml
# Plain TCP and Unix sockets, on tokio.
paho-mqtt = "2.0"

# TLS (rustls with aws-lc-rs) and WebSocket, on tokio.
paho-mqtt = { version = "2.0", features = ["tls", "websocket"] }

# TLS with ring instead of aws-lc-rs, e.g. for cross-building.
paho-mqtt = { version = "2.0", default-features = false, features = ["tokio", "tls", "ring"] }

# TLS with aws-lc-rs's FIPS-validated module.
paho-mqtt = { version = "2.0", features = ["tls", "fips"] }

# TLS through the system OpenSSL.
paho-mqtt = { version = "2.0", features = ["openssl"] }

# The smol runtime, with TLS and WebSocket.
paho-mqtt = { version = "2.0", default-features = false, features = ["smol", "smol-tls", "smol-websocket", "aws-lc"] }

# No runtime and no client: the codec types, Message, Properties, the
# options types, persistence, and serde, for tools that handle MQTT data.
paho-mqtt = { version = "2.0", default-features = false, features = ["serde"] }
```

Two rules cover most surprises:

- **Exactly one runtime backend.** `tls`, `openssl`, and `websocket` imply `tokio`, and the `smol-*` features imply `smol`. Using smol therefore means turning off the default features, which include `tokio`.
- **Turning off the default features also turns off `aws-lc`.** A build that does so and uses `tls` or `smol-tls` must name a crypto provider: `aws-lc`, `ring`, or `fips`.

## Features at a Glance

| Feature | Default | Implies | What it does |
|---|---|---|---|
| `tokio` | yes | — | The tokio runtime backend |
| `smol` | no | — | The smol runtime backend |
| `tls` | no | `tokio` | TLS through rustls: `ssl://`, `mqtts://`, `tls://`, and `wss://` with `websocket` |
| `smol-tls` | no | `smol` | TLS through rustls, for smol |
| `openssl` | no | `tokio` | TLS through the system OpenSSL |
| `openssl-vendored` | no | `openssl` | As `openssl`, with OpenSSL built from source |
| `encrypted-keys` | no | — | Password-protected (encrypted PKCS#8) client keys with `tls` or `smol-tls` |
| `websocket` | no | `tokio` | The `ws://` transport, and `wss://` with a TLS feature |
| `smol-websocket` | no | `smol` | The `ws://` transport for smol, and `wss://` with `smol-tls` |
| `aws-lc` | yes | — | aws-lc-rs as the crypto provider for rustls |
| `ring` | no | — | ring as the crypto provider for rustls |
| `fips` | no | `aws-lc` | aws-lc-rs's FIPS-validated module as the crypto provider for rustls |
| `serde` | no | — | `Serialize` and `Deserialize` for the message, options, and response types, and the codec's types |
| `utils` | no | — | Builds the command-line tools in `src/bin` |
| `_runtime` | — | — | Internal; set by both backends. Do not enable it directly |

## The Runtime Backend

The client runs the MQTT protocol on an internal async task. The backend decides which async runtime drives it, and which I/O and TLS crates it uses.

### `tokio`

The default. The client can borrow the application's tokio runtime or run its own; `CreateOptions::runtime_mode` decides which (see the README's "Runtimes" section). `tls`, `openssl`, and `websocket` are tokio features and turn it on.

### `smol`

The smol backend, with the same public API. Its TLS and WebSocket features are `smol-tls` and `smol-websocket`. OpenSSL is not available for smol.

Since `tokio` is a default feature, select smol with the defaults turned off:

```toml
paho-mqtt = { version = "2.0", default-features = false, features = ["smol"] }
```

### Exactly One

Enabling both `tokio` and `smol` is a compile error: the client would otherwise be driven by a runtime the application did not choose, with no way to tell which from the API. The error is easy to hit by accident, since `tls`, `openssl`, and `websocket` imply `tokio`. A smol build uses `smol-tls` and `smol-websocket` instead.

The public API is the same on both backends. Nothing in it is an `async fn`, and tokens are plain futures, so the client works with any executor whichever backend drives its I/O.

### No Backend

With neither backend there is no event loop and so no client: `AsyncClient`, `Client`, `Topic`, and `SyncTopic` are absent, along with `CreateOptionsBuilder::create_client`, `create_async_client`, and `create_sync_client`, `TlsOptions::on_tls_error`, and `TlsOptionsBuilder::error_callback`.

Everything else builds: the codec types, `Message`, `Properties`, `TopicMatcher`, `TopicFilter`, `Token`, the options and response types, persistence, and `Error`. This is the build for a tool that handles MQTT data without connecting, or for a crate that reads and writes client configuration (with `serde`) for an application that links the runtime itself.

## TLS

There are two TLS stacks, rustls and OpenSSL, with the same `TlsOptions` API.

### `tls` and `smol-tls`

TLS through [rustls](https://docs.rs/rustls), for tokio and smol respectively. The cryptography comes from a provider chosen by a feature of its own; see [the next section](#the-crypto-provider-for-rustls). Either one must be paired with a provider: `aws-lc` is on by default, so a build that keeps the default features needs nothing more.

The provider builds its C and assembly sources with the C compiler Cargo finds. There are no system libraries to install.

rustls takes only plaintext private keys, so a password-protected one fails the connect with an error unless the `encrypted-keys` feature is on as well. With it, the library decrypts the key with the RustCrypto `pkcs8` crate, which is crypto code outside the crypto provider, so leave it off where only validated crypto may run, as with `fips`. The key must be encrypted PKCS#8 (`ENCRYPTED PRIVATE KEY`, PBES2 with AES-CBC or 3DES-CBC); the legacy `Proc-Type: 4,ENCRYPTED` format fails the connect with an error, and `openssl pkcs8 -topk8 -v2 aes-256-cbc` converts it. A `TlsOptions::private_key_password` set for a key that isn't encrypted is ignored, as with OpenSSL. TLS 1.0 and 1.1 are not supported; asking for them gives TLS 1.2 as the minimum, with a warning.

### `openssl` and `openssl-vendored`

TLS through OpenSSL, for tokio only. Both need OpenSSL 1.1.1 or later, the first release with TLS 1.3; an older one doesn't build. `openssl` links the system's OpenSSL, which needs its development headers to build. `openssl-vendored` builds OpenSSL from source instead, which needs a C compiler and Perl, and suits targets without a system OpenSSL, such as Windows, macOS, and the static musl builds [described below](#static-builds-with-musl).

OpenSSL is the choice for private keys in the legacy `Proc-Type: 4,ENCRYPTED` format, for an organisation-supplied TLS stack, or for OpenSSL 3's own FIPS provider. That provider is configured in OpenSSL, not in this crate.

The crypto provider features (`aws-lc`, `ring`, `fips`) do nothing for OpenSSL.

### Both Stacks at Once

If both `tls` and `openssl` are enabled, rustls is used. OpenSSL is still compiled, so a build that wants OpenSSL should not enable `tls`.

## The Crypto Provider for rustls

rustls does its cryptography through a provider. The client chooses one at compile time, from these features:

| Feature | Provider | Notes |
|---|---|---|
| `aws-lc` *(default)* | [aws-lc-rs](https://docs.rs/aws-lc-rs) | rustls's own default |
| `ring` | [ring](https://docs.rs/ring) | Builds with a C compiler alone, on more targets |
| `fips` | aws-lc-rs, built with its FIPS-validated module | Needs CMake and Go to build; implies `aws-lc` |

They apply to `tls`, `smol-tls`, and the `wss://` transport over either. In a build without rustls they do nothing, so the default `aws-lc` costs nothing in a build without TLS.

### Which Provider Is Used

| Enabled | Provider used |
|---|---|
| `aws-lc` | aws-lc-rs |
| `ring` | ring |
| `ring` and `aws-lc` | ring; aws-lc-rs is still compiled |
| `fips` | aws-lc-rs's FIPS module |
| `fips` and `ring` | compile error |
| neither, with `tls` or `smol-tls` | compile error |

`ring` is used over `aws-lc` when both are on, because `ring` is only ever enabled on purpose, while `aws-lc` may be on only as a default. Both are then compiled, though. To keep aws-lc-rs out of the build entirely, turn off the default features:

```toml
paho-mqtt = { version = "2.0", default-features = false, features = ["tokio", "tls", "ring"] }
```

### aws-lc-rs or ring

- **aws-lc-rs** is the default, as it is for rustls. It is also the provider `fips` builds on, so the default and FIPS builds share one code path. It ships pre-generated bindings for the common targets; on others it needs bindgen with libclang, and sometimes CMake.
- **ring** builds with `cc` alone on a wide range of targets, which makes it the safer choice for cross-building. For that to help, aws-lc-rs must be left out of the build, which means turning off the default features as shown above.

The two offer the same TLS 1.2 and 1.3 cipher suites under the same names, which is what `TlsOptions::enabled_cipher_suites` takes. aws-lc-rs also offers the post-quantum hybrid key exchange X25519MLKEM768, and prefers it; ring has no post-quantum key exchange. For that reason rustls 0.23.48 deprecated `rustls::crypto::ring::default_provider()`, naming no replacement. The provider still works and the client still offers it, but choose `aws-lc` where a recorded TLS session must stay confidential against a future quantum computer.

The two differ in other ways that can matter:

- **P-521.** ring has no P-521 (secp521r1), so with it a server certificate signed with a P-521 key is refused, and a P-521 client key can't be used. aws-lc-rs has both. P-256 and P-384, the usual curves, work with either.
- **The first packet.** With aws-lc-rs, the client's first handshake message (the ClientHello) carries a post-quantum key share and is about 1.5 KB, against about 300 bytes with ring. It no longer fits in one TCP segment on an ordinary network, which some old firewalls and middleboxes handle badly, stalling or dropping the handshake. ring avoids it.

### `fips`

`fips` builds aws-lc-rs with `aws-lc-fips-sys`, its FIPS-validated cryptographic module, through rustls's own `fips` feature, and the client uses `rustls::crypto::default_fips_provider()`. That provider offers only FIPS-approved algorithms:

- TLS 1.3: `TLS_AES_256_GCM_SHA384` and `TLS_AES_128_GCM_SHA256`, which rustls also calls `TLS13_AES_256_GCM_SHA384` and `TLS13_AES_128_GCM_SHA256`.
- TLS 1.2: `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`, `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`, `TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384`, and `TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`.
- Key exchange: X25519MLKEM768, secp384r1, and secp256r1.

`enabled_cipher_suites` chooses among these only.

Things to know about a FIPS build:

- **Building** the FIPS module needs CMake, Go, and a C compiler, and supports fewer targets than the regular build. It is tested on Linux.
- **The dependency tree** also holds the regular `aws-lc-sys`, because rustls's `fips` feature turns on its regular aws-lc-rs support as well. Only the FIPS module is used.
- **Compliance** depends on more than the build: on using the validated module as its certificate describes, on a tested platform, and on the application's configuration. For example, turning off server certificate verification (`enable_server_cert_auth(false)`) is outside what a FIPS deployment should do. Establishing compliance is the deployment's responsibility.
- **Combining** `fips` with `ring` is a compile error, and so is `fips` without `tls` or `smol-tls`, where it would change nothing.

## WebSocket

| Feature | Backend | Transports |
|---|---|---|
| `websocket` | tokio | `ws://`; `wss://` with `tls` or `openssl` |
| `smol-websocket` | smol | `ws://`; `wss://` with `smol-tls` |

`wss://` uses the same TLS stack and crypto provider as `ssl://`. Custom HTTP headers for the upgrade request are set with `ConnectOptionsBuilder::http_headers`, and an HTTP proxy is honoured without any further feature.

MQTT goes in binary WebSocket frames. A packet may be as large over WebSocket as over any other transport: the frame and message limits follow the largest packet the client accepts, which is 256 MB unless the v5 connect properties set a Maximum Packet Size, and are never below the WebSocket library's own 16 MiB a frame and 64 MiB a message. The library reserves room for a whole frame as soon as it has read the frame's header, so a server can make the client reserve up to that limit before sending the data. A client that doesn't trust its server that far can set a Maximum Packet Size, which lowers the frame limit, to 16 MiB at the least. A text frame from the server ends the connection, as MQTT requires.

## Serialization

`serde` adds `Serialize` and `Deserialize` to `Message`, the response types, and the options types (`CreateOptions`, `ConnectOptions`, `DisconnectOptions`, `SubscribeOptions`, `TlsOptions`). It also turns on the codec's `serde` feature, for the property, reason-code, QoS, and version types, and on `bytes/serde` for payloads.

A `QoS` is written as `"QoS0"`, `"QoS1"`, or `"QoS2"`. So that data from other MQTT libraries and tools reads too, a human-readable format (JSON, TOML, YAML) may also give it as `"AtMostOnce"`, `"AtLeastOnce"`, or `"ExactlyOnce"`, or as the integer `0`, `1`, or `2`: `{"qos": 1}` reads. A `ReasonCode` is written under its variant name, such as `"NotAuthorized"`, and a human-readable format may also give its byte value, such as `135`, or the aliases `"NormalDisconnection"` and `"GrantedQos0"`; a byte the specification doesn't define is refused. An `MqttVersion` is written as `"V3_1"`, `"V3_1_1"`, or `"V5"`, and a human-readable format may also give the protocol level, `3`, `4`, or `5`. A compact format (bincode, postcard, CBOR) reads each of the three as it was written.

Fields that hold code rather than data are skipped: the authentication handler, user data, and the TLS error callback, which come back as `None` when deserialized. A user-supplied persistence store (`PersistenceType::User`) cannot be written out at all, so serializing options that hold one is an error rather than a silent change to no persistence.

`serde` needs no backend, so it combines with `default-features = false` for a crate that reads and writes client configuration without linking a runtime.

## Command-Line Tools

`utils` builds the programs in `src/bin`. There is one so far, `paho_dump_store`, which prints what a client's persistence log holds; see "Inspecting a Store" in [persistence.md](persistence.md). It needs no backend:

```bash
cargo run --features utils --bin paho_dump_store -- [--all] [--v3] <store.log | store directory>
```

## The Internal `_runtime` Feature

`_runtime` is set by both `tokio` and `smol`. It exists for Cargo's `required-features`, which is an AND list and cannot say "tokio or smol": the examples and integration tests that need some backend name `_runtime` instead. Do not enable it directly; enabling it without a backend is a compile error.

## Combinations That Do Not Build

Each of these is a `compile_error!` with a message naming the fix:

| Combination | Why | Fix |
|---|---|---|
| `tokio` and `smol` (including through `tls`, `openssl`, or `websocket` with a smol feature) | One runtime backend at a time | Pick one; use the `smol-*` features with smol |
| `tls` or `smol-tls` with no crypto provider | rustls needs one | Add `aws-lc`, `ring`, or `fips` |
| `fips` and `ring` | FIPS mode is the aws-lc-rs module | Drop `ring` |
| `fips` without `tls` or `smol-tls` | It would change nothing | Add `tls` or `smol-tls` |
| `_runtime` without a backend | It only marks that a backend is present | Enable `tokio` or `smol` |

`cargo build --all-features` and `cargo test --all-features` do not work for the same reasons. Name a feature set instead.

## Transports a Build Does Not Include

A server URI whose transport the build does not include is refused before anything is sent. The URI the client is created with is checked by `AsyncClient::new`, and the URIs in `ConnectOptions::server_uris` by `connect` (or `try_connect`):

- `ssl://`, `mqtts://`, `tls://`, or `wss://` without a TLS feature: `Error::TlsNotSupported`.
- `ws://` or `wss://` without a WebSocket feature: `Error::WebSocketNotSupported`.

## What Needs No Feature

- **TCP**: `tcp://` and `mqtt://`.
- **Unix-domain sockets**: `unix://`, on Linux and macOS.
- **HTTP proxies**: the `http_proxy` and `https_proxy` connect options, for every transport but `unix://`.
- **Persistence**: `LogPersistence`, `FilePersistence`, `MemPersistence`, and user-defined stores.
- **MQTT v3.1, v3.1.1, and v5**, including v5 enhanced authentication.

## Static Builds With musl

Rust's `*-linux-musl` targets link the C library statically by default, so an application built for one is a single executable with no shared-library dependencies. It runs on any Linux of that architecture, whatever its C library version, and in a container built `FROM scratch` or from a distroless image.

Both runtimes and every transport build this way. The C code under the TLS features — the rustls crypto provider, or OpenSSL itself — is compiled for musl too, so the build needs a C compiler that targets musl.

### Setting Up

Add the target, and a musl C compiler. On Debian and Ubuntu, `musl-tools` provides `musl-gcc`, which the `cc` crate finds for the musl targets:

```bash
rustup target add x86_64-unknown-linux-musl
sudo apt install musl-tools
cargo build --release --target x86_64-unknown-linux-musl --features tls
```

On Alpine, which uses musl itself, the ordinary toolchain (`build-base`) builds for musl natively. For other architectures, or for a complete cross toolchain from any host, [cross](https://github.com/cross-rs/cross) and [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild) provide one.

To confirm that a binary is static, `file` reports it as `static-pie linked` (or `statically linked`), and `ldd` reports `statically linked`.

### What Builds

Built on Ubuntu with `musl-tools`, for `x86_64-unknown-linux-musl`. The sizes are for the stripped release build of a small example, to compare the stacks; an application's own code adds to them.

| Features | Builds | Size |
|---|---|---|
| `tokio` or `smol`, no TLS | as is | 2.7–2.8 MiB |
| `tls,ring` / `smol-tls,ring` (defaults off) | as is | 4.3–4.4 MiB |
| `tls` / `smol-tls,aws-lc` | as is | 6.3–6.5 MiB |
| `websocket,tls` | as is | 6.9 MiB |
| `tls,fips` | with the kernel headers added; see below | 6.9 MiB |
| `openssl-vendored` | as is; builds OpenSSL, which needs Perl and `make` | 8.5 MiB |
| `openssl` | no; see below | — |

### rustls

- **ring** is the simplest: it needs only the C compiler, and gives the smallest TLS build.
- **aws-lc-rs**, the default provider, builds as it is, and adds about 2 MiB over ring.
- **fips** also needs CMake and Go, as it does on any target. Ubuntu's `musl-gcc` leaves out the Linux kernel headers, which the FIPS module includes, so the build stops at `fatal error: linux/random.h: No such file or directory`. Adding only the kernel headers to the include path is enough; a full musl cross toolchain, such as the ones cross and cargo-zigbuild use, has them already:

  ```bash
  mkdir -p ~/musl-kernel-headers
  ln -s /usr/include/linux /usr/include/asm-generic ~/musl-kernel-headers/
  ln -s /usr/include/x86_64-linux-gnu/asm ~/musl-kernel-headers/asm
  CFLAGS_x86_64_unknown_linux_musl="-idirafter $HOME/musl-kernel-headers" \
      cargo build --release --target x86_64-unknown-linux-musl --features tls,fips
  ```

  The static FIPS module runs its power-on self-tests at startup as the dynamic one does.

### OpenSSL

- **`openssl`** does not build for musl as it is. The system's OpenSSL is built for glibc, so `openssl-sys` finds none for the musl target and stops. A musl-built OpenSSL can be named with `OPENSSL_DIR` and `OPENSSL_STATIC=1`, but `openssl-vendored` does that work itself.
- **`openssl-vendored`** compiles OpenSSL from source with the musl compiler and links it statically. It is the largest build and the slowest, since OpenSSL is compiled with it.

### Running a Static Binary

- **CA certificates.** Neither TLS stack is built into a static binary with a list of trusted CAs. Both read the system's, first from the files named by `SSL_CERT_FILE` and `SSL_CERT_DIR`, then from the places Linux distributions usually keep them, such as `/etc/ssl/certs`, so a static binary finds them as a dynamically linked one does. A `FROM scratch` container has none, though: copy a CA bundle into the image and, if it is not in one of the usual places, set `SSL_CERT_FILE` to it. A client that trusts only its own CA, given with `TlsOptionsBuilder::trust_store` and `disable_default_trust_store(true)`, needs no system certificates at all.
- **Memory allocation.** musl's allocator is much slower than glibc's under load from several threads. An application that sends or receives at a high rate should consider a different global allocator, such as [mimalloc](https://docs.rs/mimalloc); that is the application's choice, not the library's.
- **Name resolution.** musl's DNS resolver is simpler than glibc's: it ignores some `resolv.conf` options, and before musl 1.2.4 it had no TCP fallback for a response too large for UDP. This rarely matters for a broker's hostname, but can in an environment that relies on those options.

### Which to Choose

For a static build, rustls is the natural fit: it needs nothing beyond a C compiler, finds the system's certificates, and gives the smaller binary. Use ring for the smallest and simplest build, the default aws-lc-rs for post-quantum key exchange, and `fips` where FIPS is required. Use `openssl-vendored` when OpenSSL itself is needed, for example for password-protected private keys.

### Windows and macOS

Neither system allows a binary that is static in the musl sense: every program links some of the operating system's libraries dynamically. Both can still have a single executable to ship, since the rustls crypto provider and a vendored OpenSSL are compiled into the binary on every platform, in a default build as in any other. What differs is the C runtime and the system libraries.

- **Windows.** On the MSVC targets Rust links Microsoft's C runtime dynamically by default, so the executable needs the Visual C++ Redistributable installed. Building with `RUSTFLAGS="-C target-feature=+crt-static"` links the C runtime in, leaving only system DLLs that every Windows installation has, such as `kernel32`, `ws2_32`, and `crypt32`. The `cc` crate compiles the crypto provider's C code to match. ring builds with MSVC alone; aws-lc-rs may need further tools on Windows, which its [build requirements](https://aws.github.io/aws-lc-rs/requirements/windows.html) list.
- **macOS.** Apple does not support linking `libSystem` statically, so `crt-static` does not apply to the Apple targets, and every binary links `libSystem.dylib` and, with rustls, the `Security` and `CoreFoundation` frameworks. These are present on every Mac, so a rustls build is already a single file to ship. `MACOSX_DEPLOYMENT_TARGET` sets the oldest macOS it runs on.
- **CA certificates.** The rustls backend reads the operating system's store on both: the Windows certificate store, and the macOS Keychain. OpenSSL reads neither, and the places it searches for certificates are those of Linux and the BSDs. With `openssl-vendored` on Windows, then, a client trusts no public CA unless `SSL_CERT_FILE` names a bundle or `TlsOptionsBuilder::trust_store` gives one.
- **OpenSSL.** On macOS, `openssl` links the `libssl` dynamic library of Homebrew or MacPorts, which another Mac may not have, so use `openssl-vendored` for a binary to ship. On Windows, `openssl-vendored` needs Perl, and NASM for OpenSSL's assembly code.

As on Linux, rustls is the better fit on both: it finds the system's certificates and needs the least to build.

## The Codec Crate's Features

`paho-mqtt-codec` is a separate crate, usable on its own by any MQTT client, broker, or tool. Its features:

| Feature | Default | What it does |
|---|---|---|
| `std` | yes | `std` support. Without it the codec is `no_std` with `alloc` |
| `serde` | no | `Serialize` and `Deserialize` for its data types |

The client depends on it with its defaults, and turns on its `serde` feature from its own. An application that uses the codec through the client's re-export (`paho_mqtt::paho_mqtt_codec`) needs nothing more.

## Examples and Tests

Most examples need a backend and are marked `required-features = ["_runtime"]`; those prefixed `tokio_` or `smol_` need that backend. With the default features, the tokio ones build as they are:

```bash
cargo build --examples
cargo run --example async_publish
cargo run --no-default-features --features smol --example smol_publish
```

The TLS and WebSocket examples (`tls_publish`, `ws_publish`) build without those features, but need them to connect. `fips_publish` is built only with `fips`, and shows a FIPS-mode connection. The test broker in `tests/broker/` serves them all; its certificates, made by `tests/broker/make_certs.sh`, use algorithms the FIPS module accepts:

```bash
cargo run --features tls,fips --example fips_publish -- mqtts://localhost:8883 tests/broker/certs/ca.crt
```

The tests:

```bash
cargo test                                             # unit tests, and integration tests against a local broker
cargo test --test integration --features tls,websocket # adds the TLS and WebSocket tests
cargo test --no-default-features --features smol,smol-tls,smol-websocket,aws-lc
```

The TLS tests bring their own broker and certificates. That broker is a rustls server built on ring, whatever provider the client under test uses, so ring appears in test builds even when the library itself is built with aws-lc-rs. To audit what an application actually links, use `cargo tree -e normal`.

## Differences From v1.x

v1.x wrapped the Paho C library, and its features were about building it:

- **Gone:** `bundled`, `build_bindgen`, `ssl`, and `vendored-ssl`. There is no C library to build or bind to, and no CMake step outside `fips` and `openssl-vendored`.
- **TLS is no longer on by default.** v1.x's defaults were `bundled` and `ssl`. Enable `tls` (rustls) or `openssl`.
- **`vendored-ssl` becomes `openssl-vendored`**, and plain `openssl` takes the place of `ssl` for the system OpenSSL.
- **New:** a choice of runtime (`tokio`, `smol`), of TLS stack (`tls`, `openssl`), of rustls crypto provider (`aws-lc`, `ring`, `fips`), and the `websocket`, `serde`, and `utils` features.
