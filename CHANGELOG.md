# Change Log
#
# Eclipse Paho MQTT Rust library.
#

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.14.2](https://github.com/eclipse/paho.mqtt.rust/compare/v0.14.1..v0.14.2) - Unreleased

This release replaces v0.14.1, which accidentally changed how a disconnect from the server is reported. It restores the v0.14.0 behavior.

- The MQTT version from the create options is now used and checked as in the C++ library (v1.7.0). A client created for v5 that published before connecting, then connected as v3, sent its saved messages again on every restart. The C library saved them under v5 names, and tried to remove v3 ones.
    - Connect options without a version (`ConnectOptions::new()`, `new_ws()`, the builder's `new()` and `new_ws()`, or `connect(None)`) use the version set with `CreateOptionsBuilder::mqtt_version()`. Before, they used v3.x. For v5, a v3 persistent session (`clean_session(false)`) becomes a v5 session that doesn't start clean and doesn't expire, unless the options set a session expiry interval. Without a version in the create options, they still use v3.x.
    - If the client can publish before connecting (`send_while_disconnected()` and `allow_disconnected_send_at_anytime()`), a version set in the create options is locked. Connecting with another version fails with `Error::WrongMqttVersion`. Any v3.x (`MqttVersion::Default`) matches a specific v3 version.
    - Such a client must have a version in the create options to publish before calling `connect()`. Otherwise the publish fails with `Error::Publish`, which returns the message, and the "wrong MQTT version" code. Publishing after calling `connect()` works, even before the connection completes.
    - Unless the version is locked, the C client is always created for v5, which lets it connect with any version. So a client created for v3 can now connect with v5.
    - The documentation of `AsyncClient::mqtt_version()` said that it returned 0 before connecting. It returns the version from the create options.
- A connect rejected by the Paho C library no longer changes the client. Since Paho C v1.3.17, a connect while another is in progress fails with `Error::CommandIgnored`, and a v5 connect after a v3 one fails with `Error::WrongMqttVersion`. `connect()` and `connect_with_callbacks()` stored the rejected options and MQTT version before calling the C library, so:
    - The options of the connect in progress were dropped, including the WebSocket HTTP headers, which the C library was still using: a use-after-free.
    - `reconnect()` then used the rejected options, and `mqtt_version()` reported the rejected version.
- With user persistence, QoS 1 and 2 publishes never completed if the store's `ClientPersistence::remove()` returned an error for a missing key, as the store in the `async_persist_publish` example does. The C library asks to remove every key that it might have used for an acknowledged message. Removing a missing key is now treated as a success, even if `remove()` fails. A failure is still reported if `contains_key()` says the key is still there.
- [#195](https://github.com/eclipse-paho/paho.mqtt.rust/issues/195) mqtt v5 subscriber disconnect problem
	- With Paho C v1.3.17, a DISCONNECT packet from a v5 server was reported twice. `start_consuming()` and `get_stream()` got two `None` values, and `start_consuming_events()` and `get_event_stream()` got `Disconnected` and then `ConnectionLost`. An application that reconnected on the first one got the second while connected, and a loop like `while let Err(_) = cli.reconnect().await` retried forever with `CommandIgnored`. Each disconnect is now reported once, as in v0.14.0.
	- With both a disconnected and a connection lost callback, only the disconnected callback is called for a DISCONNECT, as in v0.14.0. v0.14.1 called both, and its notes suggested reconnecting from the connection lost callback. An application that followed that advice should reconnect from the disconnected callback as well.
	- The disconnected callback is now called after the connection is closed, so `is_connected()` is false, and it can call `reconnect()`. Before, the client was still connected, and `reconnect()` failed with `CommandIgnored`. This needs Paho C v1.3.17. With an older library, the callback is called immediately, as before.
	- With only a connection lost callback, it's now called for a DISCONNECT. v0.14.0 never notified such an application. This needs Paho C v1.3.17.
	- `set_disconnected_callback()` works without the other callbacks. The connected and connection lost C handlers are always registered, and `remove_connected_callback()` and `remove_connection_lost_callback()` only remove the application's callback.
- An incoming message with a topic that isn't valid UTF-8, or contains a NUL character, is now dropped, with an error in the log. The Paho C library doesn't check incoming topics, and such a message from the server made the client panic in the C callback, which aborts the process.
- Getting a binary or string property from a set of `Properties` no longer wraps the memory owned by the C library in a `Vec`, which is undefined behavior. It's now copied from a slice. `Property::clone()` also copies binary data and strings directly.


## [v0.14.1](https://github.com/eclipse/paho.mqtt.rust/compare/v0.14.0..v0.14.1) - (2026-12-14) **Yanked**

This release was yanked because it accidentally changed how a disconnect from the server is reported.
This was due to an unreported change in the Paho C v1.3.17 release.

- Support for Paho C v1.3.17, via paho-mqtt-sys v0.11.1
    - [Release Notes C v1.3.17](https://github.com/eclipse-paho/paho.mqtt.c/releases/tag/v1.3.17)
    - Faster shutdowns, and numerous bug fixes.
    - For MQTT v3.1.1, `max_inflight` now also limits the number of incoming QoS 1 and 2 messages.
    - Strings and binary fields longer than 65535 bytes (topics, client ID, user name, password, will payload, property values) are now rejected with a "bad structure" error.
- `CreateOptionsBuilder::persist_qos0()` is still honoured with Paho C v1.3.17, which now only reads the fields that exist in the stated version of the C create options struct.
- The `async_subscribe` and `async_subscribe_v5` examples can take the topic filters to subscribe to on the command line, after the server URI.
- Windows bundled builds now always link to `advapi32`, which is needed by the Paho C SHA1 code in non-SSL builds, and by a statically linked OpenSSL.
- The `ssl_publish` example now requires the _ssl_ feature.
- The GitHub Actions CI now runs the build and tests on Windows and macOS, as well as Linux.
- [#266](https://github.com/eclipse-paho/paho.mqtt.rust/issues/266) Dead link in LICENSE file
    - Fixed the dead EPL v2.0 link in the LICENSE files, and the EDL v1.0 link in `notice.html` that led to a generic page.
- [#223](https://github.com/eclipse-paho/paho.mqtt.rust/issues/223) Unknown Error Recived when Subscribing.
    - An MQTT v3 subscribe refused by the server (SUBACK return code 0x80) now fails with `Error::ReasonCode(ReasonCode::UnspecifiedError)`, instead of a general failure. As in the C++ library, a failure code of 0x80 or more from the C library is treated as a reason code.
- [#234](https://github.com/eclipse-paho/paho.mqtt.rust/issues/234) Connecting twice to the same broker causes AsyncClient to get stuck
    - `AsyncClient::connect()` and `connect_with_callbacks()` now return `Error::CommandIgnored` immediately if the client is already connected. The Paho C library accepts the request but never completes it, so the token never completed.
    - The same goes for `reconnect()` and `reconnect_with_callbacks()`, and for the sync `Client`. An application that retries a reconnect until it succeeds should also stop on this error, as the library may have reconnected on its own, with automatic reconnect enabled.
    - This includes a reconnect from the disconnected callback, which the Paho C library calls while the client is still connected. Letting it through made the C library complete the reconnect twice (fail, then succeed), releasing its token twice: a use-after-free. Reconnect from the connection lost callback instead.
- [#270](https://github.com/eclipse-paho/paho.mqtt.rust/issues/270) Bad unsubscribe return codes
    - For MQTT v5, `ServerResponse::unsubscribe_many_response()` now returns the UNSUBACK reason codes. It always returned `None`, because they were reported as a `SubscribeMany` response.
- [#253](https://github.com/eclipse-paho/paho.mqtt.rust/issues/253) TopicFilter::new misses some validations as per the MQTT standard
    - New `is_topic_filter_valid()` function to check a topic filter against the MQTT rules.
    - `TopicFilter::new()` now rejects filters with a `+` or `#` that isn't a whole level by itself (like `foo+` or `foo/bar#`), a `#` that isn't the last level, and filters containing a null character.


## [v0.14.0](https://github.com/eclipse/paho.mqtt.rust/compare/v0.13.4..v0.14.0) - (2026-03-25)

- Support for Paho C v1.3.16
    - Improved performance and lower latency for connect and publish operations.
- Added synchronous (blocking) and async event streams.
    - All events from the client flow through the stream:
      Connect, Connection Lost, Disconnected, Incoming Message
- Typeof Variable Byte Integer is u32 (not i32)
- `PropertyType` enum now supports `Ord`, `PartialOrd`, and `Hash` traits
- Added a _tokio_ build feature for cargo, and a few tokio example apps.
  Enabing the feature simply builds the _tokio_ examples. (The library is still fully runtime agnostic).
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
- Bumped depedencies:
    - thiserror to v2.0
    - toml to v0.9
- [#227](https://github.com/eclipse-paho/paho.mqtt.rust/issues/227) Bump async-channel to v2
- [#248](https://github.com/eclipse-paho/paho.mqtt.rust/pull/248) Imlement binary password support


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
    - Fixes a performance issue, particularily for receiving messages.
    - New URI protocol schemes: "mqtt://" for TCP and "mqtts://" for encrypted SSL/TLS.
- [**Breaking**] Updated `CreateOptions` and `ConnectOptions` behavior:
    - The `CreateOptions` default is for a "universal" client that can connect using v3.x or v5. (This was previously specified as the v5 option).
        - Can use `CreateOptions::new_v3()` for a client that can only connect using v3.x
        - Defaults to no message persistence (i.e. persistence is opt-in).
    - The v3.x vs v5 devision is made when connecting.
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
    - _ws_publish.rs_ - Simeple websocket example with optional proxy.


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


