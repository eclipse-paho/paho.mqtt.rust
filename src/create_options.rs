// create_options.rs
//
// The set of options for creating an MQTT client.
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

/*******************************************************************************
 * Copyright (c) 2017-2026 Frank Pagliughi <fpagliughi@mindspring.com>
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

use crate::{
    ClientPersistence, Durability, MqttVersion, PersistenceType, UserData, UserPersistence,
};
use std::time::Duration;

#[cfg(any(feature = "tokio", feature = "smol"))]
use crate::{AsyncClient, Client, Result};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/////////////////////////////////////////////////////////////////////////////
//                            RuntimeMode
/////////////////////////////////////////////////////////////////////////////

/// Selects which Tokio runtime the client's internal event loop runs on.
///
/// Each [`AsyncClient`] runs a `run_event_loop` task that handles all network
/// I/O for that client. This enum controls which Tokio runtime hosts that task.
///
/// # Choosing a mode
///
/// | Situation | Recommended mode |
/// |---|---|
/// | Application already uses `#[tokio::main]` or `Runtime::block_on` | [`Auto`] (default) or [`ApplicationRuntime`] |
/// | Pure synchronous application, no existing runtime | [`Auto`] (default) or [`Shared`] |
/// | Multiple clients, want a single shared background runtime | [`Auto`] (default) or [`Shared`] |
/// | Multiple clients, want MQTT isolated from application tasks | [`Shared`] |
/// | Need explicit control over runtime thread count | [`Shared(n)`] |
///
/// Most applications can leave this at the default ([`Auto`]) and get correct
/// behaviour without any configuration.
///
/// # Runtime lifetime and threads
///
/// When the library creates its own runtime ([`Auto`] from a sync context, or
/// [`Shared`]), all clients in the process share a single runtime. The runtime
/// is created on the first client and dropped when the last client is dropped.
/// It runs as a Tokio `multi_thread` runtime with background worker thread(s).
///
/// When the library borrows the application's runtime ([`Auto`] from an async
/// context, or [`ApplicationRuntime`]), no extra threads are created for the
/// runtime itself. The application is responsible for keeping its runtime alive.
///
/// Either way, each client also spawns one lightweight OS thread for
/// dispatching received messages and connection-state callbacks to user code.
/// Each TLS connection attempt also runs a short-lived thread of its own
/// while it reads the certificates and keys, so that a slow file read does
/// not hold up the runtime.
///
/// [`Auto`]: RuntimeMode::Auto
/// [`Shared`]: RuntimeMode::Shared
/// [`Shared(n)`]: RuntimeMode::Shared
/// [`ApplicationRuntime`]: RuntimeMode::ApplicationRuntime
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum RuntimeMode {
    /// Automatically select the runtime (default).
    ///
    /// Detection happens at [`AsyncClient::new`] time:
    ///
    /// - **Inside an async context** (e.g. `#[tokio::main]`, `Runtime::block_on`,
    ///   or a running Tokio task): the current runtime is borrowed. No extra
    ///   threads are created. MQTT event-loop tasks run as peers of the
    ///   application's own tasks.
    ///
    /// - **Outside any async context** (e.g. a plain `fn main()`, a test, or a
    ///   synchronous thread): the process-wide shared runtime is used, creating
    ///   it on the first call. The runtime is a `multi_thread` Tokio runtime
    ///   with 1 worker thread by default, tuned to check for socket readiness
    ///   every couple of task polls while busy, so that one worker keeps
    ///   latency low under load (see [`Shared`]). It is dropped when the last
    ///   client that owns it is dropped.
    ///
    /// This mode is appropriate for the vast majority of applications. Switch
    /// to [`Shared`] only if you need isolation or explicit thread-count control,
    /// or to [`ApplicationRuntime`] if you need the guarantee that no
    /// library-owned runtime is ever created.
    ///
    /// # Blocking and the borrowed runtime
    ///
    /// When this mode borrows the application's runtime, the event loop runs
    /// as one of that runtime's tasks — so a *blocking* wait made from that
    /// same runtime can stop the thread the event loop needs. On a
    /// `current_thread` runtime, `Token::wait()` never returns; on a small
    /// multi-threaded one it takes a worker out of service, and enough
    /// concurrent waits will stall it.
    ///
    /// Inside async code, `.await` the token rather than waiting on it, and
    /// the question does not arise. [`Client`], whose whole
    /// API blocks, sidesteps it by using [`Shared`] when left on `Auto`.
    ///
    /// [`Shared`]: RuntimeMode::Shared
    /// [`ApplicationRuntime`]: RuntimeMode::ApplicationRuntime
    #[default]
    Auto,

    /// Always use the process-wide shared runtime, regardless of whether the
    /// caller is inside an existing Tokio runtime.
    ///
    /// The `usize` value is the number of worker threads for the shared
    /// runtime. It is honoured only when the runtime is first created;
    /// subsequent clients that specify a different value log a warning and
    /// use the existing runtime unchanged. `0` and `1` both produce a runtime
    /// with 1 worker thread; any larger value produces a runtime with that
    /// many workers.
    ///
    /// **Latency under load.** A busy worker normally checks for socket
    /// readiness only now and then, so with a single worker kept busy by a
    /// heavy publishing load, acknowledgements could wait unseen for
    /// milliseconds. The shared runtime is built to check every couple of
    /// task polls instead (Tokio's `event_interval`), which keeps the
    /// 99th-percentile publish latency at a few milliseconds even at around
    /// 100K msg/s, at no cost when idle. A second worker does as well or
    /// slightly better, since an idle worker waits on readiness directly, at
    /// the price of a thread and some more CPU per message: `Shared(2)` if
    /// tail latency under sustained load matters most.
    ///
    /// **Use this mode when:**
    /// - You want MQTT I/O to run on a dedicated runtime, isolated from the
    ///   application's own async tasks.
    /// - You want to size the runtime thread pool explicitly (e.g. `Shared(4)`
    ///   for a high-throughput gateway with many clients).
    /// - You are mixing synchronous and asynchronous code and want consistent
    ///   runtime behaviour regardless of call site.
    ///
    /// All clients created with `Shared` (or [`Auto`] from a sync context)
    /// share the same runtime instance. The runtime is kept alive by the
    /// last [`AsyncClient`] that holds it; dropping that client shuts the
    /// runtime down (blocking briefly while in-flight tasks complete).
    ///
    /// [`Auto`]: RuntimeMode::Auto
    Shared(usize),

    /// Borrow the Tokio runtime that is current when [`AsyncClient::new`] is
    /// called.
    ///
    /// This behaves like the async-context branch of [`Auto`], but is
    /// **explicit**: client creation fails with
    /// [`Error::InvalidArgument`](crate::Error) if there is no current
    /// runtime, rather than falling back to creating one.
    ///
    /// **Use this mode when:**
    /// - You want a hard guarantee that the library never creates its own
    ///   runtime or background threads (beyond the per-client event-dispatch
    ///   thread).
    /// - You are writing a library on top of paho-mqtt and want to document
    ///   that callers must supply their own runtime.
    ///
    /// The application runtime is not affected by client lifetimes: dropping
    /// all clients does not shut down the runtime.
    ///
    /// [`AsyncClient::new`] fails with
    /// [`Error::InvalidArgument`](crate::Error) if called outside a Tokio
    /// runtime context, and always with the smol backend, which has no
    /// ambient executor to borrow.
    ///
    /// [`Auto`]: RuntimeMode::Auto
    ApplicationRuntime,
}

/////////////////////////////////////////////////////////////////////////////
//                            Create Options
/////////////////////////////////////////////////////////////////////////////

/// The options for creating an MQTT client.
/// This can be constructed using a
/// [`CreateOptionsBuilder`].
///
/// The type is `#[non_exhaustive]`, so that a field can be added without a
/// breaking change: outside this crate, start from the builder or
/// [`Default`] and set the public fields, rather than writing a struct
/// literal.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[derive(Debug)]
#[non_exhaustive]
pub struct CreateOptions {
    /// The URI of the remote MQTT broker.
    /// This can be used when there's a single server URI.
    /// Alternately, for a High Availability setup, a list of server URIs
    /// can be specified in the connect options.
    pub server_uri: String,
    /// The client identifier passed to the server when the client connects.
    /// This can be empty, in which case the server will assign a random,
    /// unique identifier.
    pub client_id: String,
    /// Whether to allow messages to be sent when the client library is not
    /// connected.
    pub send_while_disconnected: bool,
    /// The most publishes held while the client is disconnected, with
    /// [`send_while_disconnected`](Self::send_while_disconnected) or
    /// [`allow_send_any_time`](Self::allow_send_any_time) on. 0 buffers
    /// none, as if both were off. Defaults to 100. See
    /// [`CreateOptionsBuilder::max_buffered_messages`].
    pub max_buffered_msgs: usize,
    /// Allow sending of messages while disconnected before a first
    /// successful connect.
    pub allow_send_any_time: bool,
    /// When the maximum number of buffered messages is reached, delete the
    /// oldest rather than discard the newest.
    pub delete_oldest: bool,
    /// The most inbound QoS 0 messages held for an application that is not
    /// taking them; 0 means no limit. Defaults to 1024. See
    /// [`CreateOptionsBuilder::max_held_qos0_messages`].
    pub max_held_qos0_msgs: usize,
    /// The most bytes (topics and payloads) of inbound QoS 0 messages held
    /// for an application that is not taking them; 0 means no limit.
    /// Defaults to 16 MiB. See
    /// [`CreateOptionsBuilder::max_held_qos0_bytes`].
    pub max_held_qos0_bytes: usize,
    /// Whether the messages an earlier run of the program left in the
    /// persistence store are restored. Defaults to `false`.
    ///
    /// The store is opened by the client's first connect attempt, and kept
    /// open until the client is dropped. With this set, that first attempt
    /// reads it back: publishes that were never sent go out once the client
    /// connects, in the order they were made and ahead of anything
    /// published since, and, unless the connection starts clean, the
    /// session's in-flight messages are restored with it. Nobody holds a
    /// token for a restored message, so its outcome is logged. A store that
    /// cannot be listed fails the connect with
    /// [`Error::Persistence`](crate::Error::Persistence). An entry that cannot
    /// be used does not: it is skipped and logged.
    ///
    /// When `false`, the first attempt clears the store instead, so the
    /// client starts afresh and **a restart discards whatever was stored**,
    /// unsent publishes included, as in v1.x with `restoreMessages` off. A
    /// store that cannot be cleared is logged, left unread, and does not
    /// stop the connect. v1.x restored by default; here it is a choice to
    /// make, since messages from an earlier run arriving at a broker,
    /// possibly long after they were made, should not be a surprise.
    pub restore_msgs: bool,
    /// Whether QoS 0 messages buffered while disconnected are written to
    /// the persistence store, as QoS 1 and 2 ones always are. Defaults to
    /// `true`, as in v1.x.
    ///
    /// This does not decide whether a QoS 0 publish made while disconnected
    /// is buffered: with
    /// [`send_while_disconnected`](Self::send_while_disconnected) on, it is
    /// queued for the next connection either way, as in v1.x. With this
    /// off, it is held in memory only, and lost if the program stops before
    /// it is sent. A QoS 0 message that has been sent is never stored: it
    /// has nothing to acknowledge, so nothing to recover.
    pub persist_qos0: bool,
    /// How far the file persistence store goes to keep a message before
    /// the client sends it. Defaults to [`Durability::Buffered`].
    ///
    /// [`Buffered`](Durability::Buffered): an entry is written and left in
    /// the kernel's page cache, so it survives the process dying, but not
    /// the machine losing power. [`Durable`](Durability::Durable): it is
    /// flushed to the disk as well, at the cost of waiting for the disk —
    /// which the client does on the store's own thread, so the event loop
    /// is not held up, but the publish it belongs to is.
    ///
    /// Applies to [`PersistenceType::File`] and
    /// [`FilePath`](PersistenceType::FilePath). A store of your own decides
    /// its own durability.
    pub persistence_durability: Durability,
    /// How long the client waits for the persistence store before giving
    /// up on the connection. Defaults to 30 seconds; zero means forever.
    ///
    /// A message is stored before it goes on the wire, so a store that
    /// stops answering would otherwise stop the session silently and for
    /// good. Instead the session ends with an error and reconnects as
    /// usual, in the same way it would for a broker that stopped
    /// answering. The store's own thread may still be stuck in the call;
    /// nothing else touches the store, so the next session's work simply
    /// queues behind it.
    ///
    /// The same limit applies to the calls the first connection attempt
    /// makes on the store — opening it, and reading it back or clearing it
    /// — which run on the store's thread behind whatever is queued there. A store that does not answer fails the attempt with
    /// [`Error::Persistence`](crate::Error), and a `disconnect()` made
    /// meanwhile is answered at once, rather than either waiting for as
    /// long as the store stays stuck.
    pub persist_timeout: Duration,
    /// The MQTT protocol version to use for connections from this client.
    /// Defaults to v5, which enables a persistence store compatible with
    /// either v3.x or v5 connections.
    pub mqtt_version: MqttVersion,
    /// The type of persistence used by the client.
    pub persistence: PersistenceType,
    /// User-defined data to store in the client, if any
    ///
    /// Skipped by `serde`: this is a `Box<dyn Any>`, which has no
    /// representation to write or read back.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub user_data: Option<UserData>,
    /// Which Tokio runtime the client's event loop runs on.
    /// See [`RuntimeMode`] for the available options and guidance on choosing.
    pub runtime_mode: RuntimeMode,
}

impl CreateOptions {
    /// Create a new set of create options with the specified URL
    /// and Client ID.
    ///
    /// Persistence is left at the default, [`PersistenceType::None`]. This
    /// differs from building the options from a `(server_uri, client_id)`
    /// tuple, which turns on file persistence as v1.x did.
    pub fn new<U, C>(server_uri: U, client_id: C) -> Self
    where
        U: Into<String>,
        C: Into<String>,
    {
        Self {
            server_uri: server_uri.into(),
            client_id: client_id.into(),
            ..Self::default()
        }
    }

    /// Create a new set of create options for an MQTT v3.1.1 client with
    /// the specified URL and Client ID.
    ///
    /// The v1.x `new_v3()` took no arguments, so a call written against it
    /// still needs the server URI and client ID added. Equivalent to
    /// [`new`](Self::new) followed by setting
    /// [`mqtt_version`](Self::mqtt_version) to [`MqttVersion::V3_1_1`].
    ///
    /// [`MqttVersion::V3_1_1`]: crate::MqttVersion::V3_1_1
    pub fn new_v3<U, C>(server_uri: U, client_id: C) -> Self
    where
        U: Into<String>,
        C: Into<String>,
    {
        Self {
            mqtt_version: MqttVersion::V3_1_1,
            ..Self::new(server_uri, client_id)
        }
    }

    /// Create a new set of create options for an MQTT v5 client with the
    /// specified URL and Client ID.
    ///
    /// v5 is the default, so this is the same as [`new`](Self::new); it
    /// names the version for code that wants to say so, as
    /// [`ConnectOptions::new_v5`](crate::ConnectOptions::new_v5) does.
    pub fn new_v5<U, C>(server_uri: U, client_id: C) -> Self
    where
        U: Into<String>,
        C: Into<String>,
    {
        Self {
            mqtt_version: MqttVersion::V5,
            ..Self::new(server_uri, client_id)
        }
    }

    /// Gets the MQTT protocol version used when creating the client.
    ///
    /// This version is used by the client as the default when connecting.
    /// It can be overridden in the connect options to request a different
    /// version, but typically this is the highest version that can be used
    /// by the client.
    ///
    /// The fields of this struct are public, so new code can simply read
    /// [`mqtt_version`](Self::mqtt_version). The accessors are kept for
    /// compatibility with the v1.x API.
    pub fn mqtt_version(&self) -> MqttVersion {
        self.mqtt_version
    }

    /// Gets the raw, integer value of the MQTT version.
    pub fn mqtt_version_raw(&self) -> u32 {
        self.mqtt_version as u32
    }

    /// Checks the options for values that cannot work, so that they can be
    /// tested before a client is created. [`AsyncClient::new`] and
    /// [`Client::new`] make the same checks, failing with the same error.
    ///
    /// - The server URI, if one is given, must be one the client can parse:
    ///   a known scheme, a host, a valid port, a path only on a WebSocket
    ///   URI, and no user name or password, which go in the connect options.
    ///   In a build with a runtime, the build must also support its
    ///   transport, failing with [`Error::TlsNotSupported`] or
    ///   [`Error::WebSocketNotSupported`] otherwise. Without a runtime there
    ///   is no client, so the URI may name any transport.
    /// - File persistence ([`PersistenceType::File`] or
    ///   [`FilePath`](PersistenceType::FilePath)) needs a client ID: the
    ///   store is named after it, and a client without one never resumes a
    ///   session.
    ///
    /// Other failures are [`Error::InvalidArgument`], saying what is wrong.
    ///
    /// [`AsyncClient::new`]: crate::AsyncClient::new
    /// [`Client::new`]: crate::Client::new
    /// [`Error::TlsNotSupported`]: crate::Error::TlsNotSupported
    /// [`Error::WebSocketNotSupported`]: crate::Error::WebSocketNotSupported
    /// [`Error::InvalidArgument`]: crate::Error::InvalidArgument
    pub fn check(&self) -> crate::Result<()> {
        if self.client_id.is_empty()
            && matches!(
                self.persistence,
                PersistenceType::File | PersistenceType::FilePath(_)
            )
        {
            return Err(crate::Error::InvalidArgument(
                "file persistence needs a client ID".into(),
            ));
        }
        if !self.server_uri.is_empty() {
            crate::server_uri::check(&self.server_uri)?;
        }
        Ok(())
    }
}

impl Default for CreateOptions {
    fn default() -> Self {
        Self {
            server_uri: String::new(),
            client_id: String::new(),
            send_while_disconnected: false,
            max_buffered_msgs: 100,
            allow_send_any_time: false,
            delete_oldest: false,
            max_held_qos0_msgs: 1024,
            max_held_qos0_bytes: 16 * 1024 * 1024,
            restore_msgs: false,
            persist_qos0: true,
            persistence_durability: Durability::default(),
            persist_timeout: Duration::from_secs(30),
            mqtt_version: MqttVersion::default(),
            persistence: PersistenceType::default(),
            user_data: None,
            runtime_mode: RuntimeMode::default(),
        }
    }
}

impl From<String> for CreateOptions {
    fn from(server_uri: String) -> Self {
        Self {
            server_uri,
            ..Self::default()
        }
    }
}

impl<'a> From<&'a str> for CreateOptions {
    fn from(server_uri: &'a str) -> Self {
        Self::from(server_uri.to_string())
    }
}

impl From<(String, String)> for CreateOptions {
    /// Constructs the create options from two strings giving the server URI
    /// and Client ID.
    ///
    /// A non-empty client ID turns on [`PersistenceType::File`], as in v1.x;
    /// [`CreateOptions::new`] does not.
    fn from((server_uri, client_id): (String, String)) -> Self {
        let mut opts = Self {
            server_uri,
            client_id,
            ..Self::default()
        };
        // Unlike `CreateOptions::new`, which leaves the default of no
        // persistence: a client given an ID this way gets a file store, as in
        // v1.x, whose code relies on it.
        if !opts.client_id.is_empty() {
            opts.persistence = PersistenceType::File;
        }
        opts
    }
}

impl<'a, 'b> From<(&'a str, &'b str)> for CreateOptions {
    /// Constructs the create options from two string references giving the
    /// server URI and Client ID.
    ///
    /// A non-empty client ID turns on [`PersistenceType::File`], as in v1.x;
    /// [`CreateOptions::new`] does not.
    fn from((server_uri, client_id): (&'a str, &'b str)) -> Self {
        Self::from((server_uri.to_string(), client_id.to_string()))
    }
}

impl From<CreateOptionsBuilder> for CreateOptions {
    fn from(val: CreateOptionsBuilder) -> Self {
        val.finalize()
    }
}

/////////////////////////////////////////////////////////////////////////////
//                                Builder
/////////////////////////////////////////////////////////////////////////////

/// Builder to construct client creation options.
///
/// Unlike the connect, disconnect, subscribe, and TLS options builders,
/// whose setters take `&mut self` and whose `finalize()` copies the options
/// out, this one is consumed: each setter takes the builder and returns it,
/// and [`finalize`](Self::finalize) and the `create_*` functions take it.
/// That is because the options hold what can't be copied, the
/// [`user_data`](Self::user_data) and a
/// [`user_persistence`](Self::user_persistence) store, which belong to the
/// one client made from them. A builder that is finished can't be used
/// again, and the compiler says so.
///
/// To set an option only in some cases, assign the builder back:
///
/// ```
/// use paho_mqtt as mqtt;
///
/// # let client_id: Option<&str> = Some("client1");
/// let mut builder = mqtt::CreateOptionsBuilder::new().server_uri("mqtt://my_server:1883");
/// if let Some(id) = client_id {
///     builder = builder.client_id(id);
/// }
/// let opts = builder.finalize();
/// # assert_eq!(opts.client_id, "client1");
/// ```
///
/// # Examples
///
/// ```
/// use paho_mqtt as mqtt;
///
/// let opts = mqtt::CreateOptionsBuilder::new()
///     .server_uri("mqtt://my_server:1883")
///     .client_id("client1")
///     .finalize();
///
/// # #[cfg(any(feature = "tokio", feature = "smol"))]
/// let cli = mqtt::AsyncClient::new(opts).unwrap();
/// ```
#[derive(Debug, Default)]
pub struct CreateOptionsBuilder {
    opts: CreateOptions,
}

impl CreateOptionsBuilder {
    /// Creates a default client create options builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a client create options builder for an MQTT v3.1.1 client.
    ///
    /// Identical to [`new`](Self::new) but for the protocol version, which
    /// defaults to v5. Note that this is the version the *client* is created
    /// with; the connect options can still ask for a different one.
    pub fn new_v3() -> Self {
        Self::default().mqtt_version(MqttVersion::V3_1_1)
    }

    /// Creates a client create options builder for an MQTT v5 client.
    ///
    /// v5 is the default, so this is the same as [`new`](Self::new); it
    /// names the version for code that wants to say so, as
    /// [`ConnectOptionsBuilder::new_v5`](crate::ConnectOptionsBuilder::new_v5)
    /// does. As with [`new_v3`](Self::new_v3), this is the version the
    /// *client* is created with; the connect options can still ask for a
    /// different one.
    pub fn new_v5() -> Self {
        Self::default().mqtt_version(MqttVersion::V5)
    }

    /// Sets the URI of the MQTT broker.
    /// Alternately, the application can specify multiple servers via the
    /// connect options.
    ///
    /// # Arguments
    ///
    /// `server_uri` The URI string to specify the server in the form
    ///              _protocol://host:port_, where the protocol is one of
    ///              _tcp_ or _mqtt_ (plain TCP, port 1883 by default),
    ///              _ssl_, _mqtts_, or _tls_ (TLS, port 8883), _ws_
    ///              (WebSocket, port 80), or _wss_ (WebSocket over TLS,
    ///              port 443); with no protocol, plain TCP. A Unix-domain
    ///              socket, on Unix, is _unix://path_. TLS and WebSocket
    ///              need the build features that provide them. The host
    ///              can be an IP address or domain name. An IPv6 address goes in brackets, as
    ///              in any URI: `tcp://[::1]:1883`. A WebSocket URI may go
    ///              on with a path and query (`ws://host/mqtt?a=1`), which
    ///              are sent in its HTTP request; any other may not. The
    ///              user name and password go in the connect options, not
    ///              in the URI (`user@host` is refused).
    pub fn server_uri<S: Into<String>>(mut self, server_uri: S) -> Self {
        self.opts.server_uri = server_uri.into();
        self
    }

    /// Sets the client identifier string that is sent to the server.
    /// The client ID is a unique name to identify the client to the server,
    /// which can be used if the client desires the server to hold state
    /// about the session. If the client requests a clean session, this can
    /// be an empty string, in which case the server will assign a random
    /// name for the client.
    ///
    /// The broker is required to honor a client ID of up to 23 bytes, but
    /// could honor longer ones, depending on the broker.
    ///
    /// Note that if this is an empty string, the clean session parameter
    /// *must* be set to _true_.
    ///
    /// # Arguments
    ///
    /// `client_id` A UTF-8 string identifying the client to the server.
    ///
    pub fn client_id<S: Into<String>>(mut self, client_id: S) -> Self {
        self.opts.client_id = client_id.into();
        self
    }

    /// Sets the type of persistence used by the client.
    ///
    /// The default is [`PersistenceType::None`]: in-flight messages are kept
    /// in memory only, and are lost if the application exits. File
    /// persistence needs a client ID; see [`PersistenceType`].
    ///
    /// # Arguments
    ///
    /// `persist` The type of persistence to use.
    ///
    pub fn persistence<P>(mut self, persist: P) -> Self
    where
        P: Into<PersistenceType>,
    {
        self.opts.persistence = persist.into();
        self
    }

    /// Sets a user-defined persistence store.
    /// This sets the persistence to use a custom one defined by the
    /// application. This can be anything that implements the
    /// `ClientPersistence` trait.
    ///
    /// # Arguments
    ///
    /// `persist` An application-defined custom persistence store.
    ///
    pub fn user_persistence<T>(mut self, persistence: T) -> Self
    where
        T: ClientPersistence + 'static,
    {
        let persistence: Box<dyn ClientPersistence> = Box::new(persistence);
        self.opts.persistence = PersistenceType::User(UserPersistence::from(persistence));
        self
    }

    /// Sets the most inbound QoS 0 messages the client holds for an
    /// application that is not taking them; 0 means no limit. The default
    /// is 1024.
    ///
    /// Normally an application that falls behind makes the client stop
    /// reading, and TCP flow control holds the broker back. But while one of
    /// the client's own operations awaits an acknowledgement, it must keep
    /// reading — the acknowledgement may be behind the backlog, and a
    /// callback waiting on it would never return — so what it reads is held.
    /// QoS 1/2 messages held are not acknowledged, and the broker's in-flight
    /// window bounds them; QoS 0 messages have no such bound, and beyond
    /// this limit, or [`max_held_qos0_bytes`](Self::max_held_qos0_bytes),
    /// newly arrived ones are dropped, as at-most-once delivery allows. A
    /// warning is logged when dropping starts, and the number dropped when
    /// reading resumes.
    pub fn max_held_qos0_messages(mut self, n: usize) -> Self {
        self.opts.max_held_qos0_msgs = n;
        self
    }

    /// Sets the most bytes, counting topics and payloads, of inbound QoS 0
    /// messages the client holds for an application that is not taking
    /// them; 0 means no limit. The default is 16 MiB. See
    /// [`max_held_qos0_messages`](Self::max_held_qos0_messages).
    pub fn max_held_qos0_bytes(mut self, n: usize) -> Self {
        self.opts.max_held_qos0_bytes = n;
        self
    }

    /// Sets the most publishes held while the client is disconnected, to be
    /// sent when it connects. The default is 100.
    ///
    /// It applies only with
    /// [`send_while_disconnected`](Self::send_while_disconnected) or
    /// [`allow_disconnected_send_at_anytime`](Self::allow_disconnected_send_at_anytime)
    /// on, and only to publishes made while disconnected, or still waiting
    /// to be sent when a connection ends. A connected client queues
    /// publishes without this limit. Once it is reached, a new publish fails
    /// with [`Error::Disconnected`](crate::Error::Disconnected), or with
    /// [`delete_oldest_messages`](Self::delete_oldest_messages) the oldest
    /// one held does.
    ///
    /// Zero buffers nothing, so a publish made while disconnected fails at
    /// once, whatever the other settings say; the order the settings are
    /// made in doesn't matter. v1.x raised a limit under 4 to 4, which the
    /// C library needed even while connected, and turned
    /// `send_while_disconnected` off for zero; neither is done now.
    ///
    /// # Arguments
    ///
    /// `n` The most publishes that can be buffered.
    ///
    pub fn max_buffered_messages(mut self, n: usize) -> Self {
        self.opts.max_buffered_msgs = n;
        self
    }

    /// Allow the application to send (publish) messages while disconnected.
    ///
    /// If this is disabled, then any time the app tries to publish while
    /// disconnected results in a "disconnected" error from the client.
    /// When enabled, the application can queue up to
    /// [`max_buffered_messages()`](Self::max_buffered_messages) while off-line.
    ///
    /// # Arguments
    ///
    /// `on` Whether to allow off-line buffering in the client.
    ///
    pub fn send_while_disconnected(mut self, on: bool) -> Self {
        self.opts.send_while_disconnected = on;
        self
    }

    /// Allow sending of messages while disconnected before a first successful
    /// connect.
    pub fn allow_disconnected_send_at_anytime(mut self, allow: bool) -> Self {
        self.opts.allow_send_any_time = allow;
        self
    }

    /// When the maximum number of buffered messages is reached, delete the
    /// oldest rather than the newest.
    pub fn delete_oldest_messages(mut self, delete_oldest: bool) -> Self {
        self.opts.delete_oldest = delete_oldest;
        self
    }

    /// Whether the messages an earlier run of the program left in the
    /// persistence store are restored. Defaults to `false`, in which case a
    /// restart discards them.
    ///
    /// See [`CreateOptions::restore_msgs`].
    pub fn restore_messages(mut self, restore: bool) -> Self {
        self.opts.restore_msgs = restore;
        self
    }

    /// Whether QoS 0 messages buffered while disconnected are written to
    /// the persistence store. Defaults to `true`, as in v1.x.
    ///
    /// See [`CreateOptions::persist_qos0`].
    pub fn persist_qos0(mut self, persist: bool) -> Self {
        self.opts.persist_qos0 = persist;
        self
    }

    /// How far the file persistence store goes to keep a message before
    /// the client sends it. Defaults to [`Durability::Buffered`].
    ///
    /// See [`CreateOptions::persistence_durability`].
    pub fn persistence_durability(mut self, durability: Durability) -> Self {
        self.opts.persistence_durability = durability;
        self
    }

    /// How long to wait for the persistence store before giving up on the
    /// connection. Defaults to 30 seconds; zero means forever.
    ///
    /// See [`CreateOptions::persist_timeout`].
    pub fn persist_timeout(mut self, timeout: Duration) -> Self {
        self.opts.persist_timeout = timeout;
        self
    }

    /// Sets the MQTT protocol version for connections from this client.
    pub fn mqtt_version<V: Into<MqttVersion>>(mut self, ver: V) -> Self {
        self.opts.mqtt_version = ver.into();
        self
    }

    /// Sets the user-defined data structure for the client.
    pub fn user_data(mut self, data: UserData) -> Self {
        self.opts.user_data = Some(data);
        self
    }

    /// Use the process-wide shared runtime with `num_threads` worker threads.
    ///
    /// Sets [`RuntimeMode::Shared(num_threads)`](RuntimeMode::Shared). The
    /// thread count is honoured only when the shared runtime is first created;
    /// if it already exists the existing thread count is kept and a warning is
    /// logged. `0` and `1` both produce 1 worker thread.
    ///
    /// One worker suits most applications; `2` can lower tail latency under a
    /// sustained heavy load. See [`RuntimeMode::Shared`].
    pub fn shared_runtime(mut self, num_threads: usize) -> Self {
        self.opts.runtime_mode = RuntimeMode::Shared(num_threads);
        self
    }

    /// Use the Tokio runtime that is current when [`AsyncClient::new`] is
    /// called.
    ///
    /// Sets [`RuntimeMode::ApplicationRuntime`]. Creating the client fails
    /// with [`Error::InvalidArgument`](crate::Error) if there is no current
    /// Tokio runtime.
    pub fn use_application_runtime(mut self) -> Self {
        self.opts.runtime_mode = RuntimeMode::ApplicationRuntime;
        self
    }

    /// Constructs a set of create options from the builder information.
    pub fn finalize(self) -> CreateOptions {
        self.opts
    }

    /// Finalize the builder and create an asynchronous client.
    ///
    /// This is the same as [`create_async_client()`](Self::create_async_client),
    /// and returns an [`AsyncClient`] as it did in v1.x. For the blocking
    /// [`Client`], use [`create_sync_client()`](Self::create_sync_client).
    ///
    /// Needs a runtime feature (`tokio` or `smol`) to drive the client.
    #[cfg(any(feature = "tokio", feature = "smol"))]
    pub fn create_client(self) -> Result<AsyncClient> {
        self.create_async_client()
    }

    /// Finalize the builder and create an asynchronous client.
    ///
    /// Needs a runtime feature (`tokio` or `smol`) to drive the client.
    #[cfg(any(feature = "tokio", feature = "smol"))]
    pub fn create_async_client(self) -> Result<AsyncClient> {
        AsyncClient::new(self.finalize())
    }

    /// Finalize the builder and create a synchronous (blocking) client.
    ///
    /// Needs a runtime feature (`tokio` or `smol`) to drive the client.
    #[cfg(any(feature = "tokio", feature = "smol"))]
    pub fn create_sync_client(self) -> Result<Client> {
        Client::new(self.finalize())
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    /// File persistence needs a client ID, and a server URI must parse.
    /// Whether the build supports the URI's transport matters only in a
    /// build with a runtime.
    #[test]
    fn test_check() {
        use crate::Error;
        assert!(CreateOptions::default().check().is_ok());
        assert!(CreateOptions::new("tcp://broker:1883", "").check().is_ok());

        for persistence in [PersistenceType::File, PersistenceType::FilePath("x".into())] {
            let opts = CreateOptionsBuilder::new()
                .persistence(persistence)
                .finalize();
            assert!(
                matches!(opts.check(), Err(Error::InvalidArgument(m)) if m.contains("client ID"))
            );
        }
        let opts = CreateOptionsBuilder::new()
            .client_id("me")
            .persistence(PersistenceType::File)
            .finalize();
        assert!(opts.check().is_ok());

        for uri in [
            "tcp://broker:notaport",
            "tcp://user@broker",
            "tcp://broker/x",
        ] {
            assert!(
                matches!(
                    CreateOptions::from(uri).check(),
                    Err(Error::InvalidArgument(_))
                ),
                "{uri}"
            );
        }

        #[cfg(not(any(feature = "tokio", feature = "smol")))]
        for uri in ["ssl://broker", "wss://broker/mqtt"] {
            assert!(CreateOptions::from(uri).check().is_ok(), "{uri}");
        }
        #[cfg(all(
            any(feature = "tokio", feature = "smol"),
            not(any(feature = "websocket", feature = "smol-websocket"))
        ))]
        assert!(matches!(
            CreateOptions::from("ws://broker/mqtt").check(),
            Err(Error::WebSocketNotSupported)
        ));
    }

    #[test]
    fn test_default() {
        let opts = CreateOptions::default();
        assert_eq!("", &opts.server_uri);
        assert_eq!("", &opts.client_id);
        assert!(!opts.send_while_disconnected);
        assert_eq!(100, opts.max_buffered_msgs);
        assert!(matches!(opts.persistence, PersistenceType::None));
        assert_eq!(opts.persistence_durability, Durability::Buffered);
        assert_eq!(opts.max_held_qos0_msgs, 1024);
        assert_eq!(opts.max_held_qos0_bytes, 16 * 1024 * 1024);
    }

    /// The held QoS 0 limits are set by the builder, zero included (no
    /// limit), and reach the event loop's configuration.
    #[test]
    fn test_held_qos0_limits() {
        let opts = CreateOptionsBuilder::new()
            .max_held_qos0_messages(0)
            .max_held_qos0_bytes(4096)
            .finalize();
        assert_eq!(opts.max_held_qos0_msgs, 0);
        assert_eq!(opts.max_held_qos0_bytes, 4096);
        #[cfg(any(feature = "tokio", feature = "smol"))]
        {
            let cfg = crate::runtime::OfflineConfig::from(&opts);
            assert_eq!((cfg.max_held_qos0_msgs, cfg.max_held_qos0_bytes), (0, 4096));
        }
    }

    #[test]
    fn test_from_string() {
        const HOST: &str = "localhost";
        let opts = CreateOptions::from(HOST);
        assert_eq!(HOST, &opts.server_uri);
        assert_eq!("", &opts.client_id);
    }

    #[test]
    fn test_from_tuple() {
        const HOST: &str = "localhost";
        const ID: &str = "bubba";
        let opts = CreateOptions::from((HOST, ID));
        assert_eq!(HOST, &opts.server_uri);
        assert_eq!(ID, &opts.client_id);
        assert!(matches!(opts.persistence, PersistenceType::File));
    }

    #[test]
    fn test_builder() {
        const HOST: &str = "localhost";
        const ID: &str = "bubba";
        const MAX_BUF_MSGS: usize = 250;

        let opts = CreateOptionsBuilder::new()
            .server_uri(HOST)
            .client_id(ID)
            .max_buffered_messages(MAX_BUF_MSGS)
            .finalize();

        assert_eq!(HOST, &opts.server_uri);
        assert_eq!(ID, &opts.client_id);
        assert!(!opts.send_while_disconnected);
        assert_eq!(MAX_BUF_MSGS, opts.max_buffered_msgs);

        let opts = CreateOptionsBuilder::new()
            .server_uri(HOST)
            .client_id(ID)
            .send_while_disconnected(true)
            .max_buffered_messages(MAX_BUF_MSGS)
            .finalize();

        assert_eq!(HOST, &opts.server_uri);
        assert_eq!(ID, &opts.client_id);
        assert!(opts.send_while_disconnected);
        assert_eq!(MAX_BUF_MSGS, opts.max_buffered_msgs);
    }

    // The buffer limit is kept as given, small ones and zero included, and
    // leaves `send_while_disconnected` alone, so the order of the two calls
    // doesn't matter.
    #[test]
    fn test_max_buffered_messages_is_kept_as_given() {
        for n in [0, 1, 3, 4, 100] {
            let opts = CreateOptionsBuilder::new()
                .max_buffered_messages(n)
                .finalize();
            assert_eq!(n, opts.max_buffered_msgs);
        }
        let a = CreateOptionsBuilder::new()
            .max_buffered_messages(0)
            .send_while_disconnected(true)
            .finalize();
        let b = CreateOptionsBuilder::new()
            .send_while_disconnected(true)
            .max_buffered_messages(0)
            .finalize();
        for opts in [a, b] {
            assert!(opts.send_while_disconnected);
            assert_eq!(0, opts.max_buffered_msgs);
        }
    }

    /// The configuration round-trips; the user data does not, being a
    /// `Box<dyn Any>`.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_round_trip() {
        let opts = CreateOptionsBuilder::new()
            .server_uri("mqtt://localhost:1883")
            .client_id("cli-1")
            .send_while_disconnected(true)
            .max_buffered_messages(50)
            .delete_oldest_messages(true)
            .persist_qos0(false)
            .persistence_durability(Durability::Durable)
            .mqtt_version(MqttVersion::V3_1_1)
            .persistence(PersistenceType::FilePath("/var/mqtt".into()))
            .shared_runtime(2)
            .user_data(Box::new(42u32))
            .finalize();
        assert!(opts.user_data.is_some());

        let back: CreateOptions =
            serde_json::from_str(&serde_json::to_string(&opts).unwrap()).unwrap();
        assert_eq!(back.server_uri, "mqtt://localhost:1883");
        assert_eq!(back.client_id, "cli-1");
        assert!(back.send_while_disconnected);
        assert_eq!(back.max_buffered_msgs, 50);
        assert!(back.delete_oldest);
        assert!(!back.persist_qos0);
        assert_eq!(back.persistence_durability, Durability::Durable);
        assert_eq!(back.mqtt_version, MqttVersion::V3_1_1);
        assert!(
            matches!(back.persistence, PersistenceType::FilePath(ref p) if p.as_os_str() == "/var/mqtt")
        );
        assert!(matches!(back.runtime_mode, RuntimeMode::Shared(2)));
        assert!(back.user_data.is_none(), "`dyn Any` cannot be read back");
    }

    /// The two client constructors differ only in the type they hand back;
    /// the annotations below are the point of the test.
    #[cfg(any(feature = "tokio", feature = "smol"))]
    #[test]
    fn test_client_constructors() {
        let opts = || {
            CreateOptionsBuilder::new()
                .server_uri("tcp://localhost:1883")
                .client_id("ctor-test")
        };

        let acli: crate::AsyncClient = opts().create_async_client().unwrap();
        assert_eq!(acli.client_id(), "ctor-test");

        // As in v1.x, `create_client()` makes the async client.
        let acli2: crate::AsyncClient = opts().create_client().unwrap();
        assert_eq!(acli2.client_id(), "ctor-test");

        let scli: crate::Client = opts().create_sync_client().unwrap();
        assert_eq!(scli.client_id(), "ctor-test");

        let direct = crate::Client::new(opts().finalize()).unwrap();
        assert_eq!(direct.client_id(), scli.client_id());
    }

    /// A configuration file need only name what it changes.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_partial_input_uses_defaults() {
        let opts: CreateOptions =
            serde_json::from_str(r#"{"server_uri":"mqtt://host:1883"}"#).unwrap();
        let dflt = CreateOptions::default();
        assert_eq!(opts.server_uri, "mqtt://host:1883");
        assert_eq!(opts.max_buffered_msgs, dflt.max_buffered_msgs);
        assert_eq!(opts.mqtt_version, dflt.mqtt_version);
        assert!(matches!(opts.runtime_mode, RuntimeMode::Auto));
    }

    // The v1.x `new_v3()` constructors, restored. The builder's takes no
    // arguments, as it did then; `CreateOptions::new_v3` has to take the URI
    // and client ID, since v2's `new` does.
    #[test]
    fn test_new_v3() {
        let opts = CreateOptions::new_v3("tcp://localhost:1883", "myid");
        assert_eq!(MqttVersion::V3_1_1, opts.mqtt_version);
        assert_eq!("tcp://localhost:1883", &opts.server_uri);
        assert_eq!("myid", &opts.client_id);

        let opts = CreateOptionsBuilder::new_v3().finalize();
        assert_eq!(MqttVersion::V3_1_1, opts.mqtt_version);

        // Still v5 without it.
        assert_eq!(
            MqttVersion::V5,
            CreateOptionsBuilder::new().finalize().mqtt_version
        );
    }

    // The v5 counterparts name the default version, matching the connect
    // options' `new_v5()`.
    #[test]
    fn test_new_v5() {
        let opts = CreateOptions::new_v5("tcp://localhost:1883", "myid");
        assert_eq!(MqttVersion::V5, opts.mqtt_version);
        assert_eq!("tcp://localhost:1883", &opts.server_uri);
        assert_eq!("myid", &opts.client_id);

        let opts = CreateOptionsBuilder::new_v5().client_id("me").finalize();
        assert_eq!(MqttVersion::V5, opts.mqtt_version);
        assert_eq!("me", &opts.client_id);
    }

    // The accessors removed when the field became public.
    #[test]
    fn test_version_accessors() {
        let opts = CreateOptionsBuilder::new()
            .mqtt_version(MqttVersion::V3_1_1)
            .finalize();
        assert_eq!(MqttVersion::V3_1_1, opts.mqtt_version());
        assert_eq!(4, opts.mqtt_version_raw());

        let opts = CreateOptions::default();
        assert_eq!(MqttVersion::V5, opts.mqtt_version());
        assert_eq!(5, opts.mqtt_version_raw());
    }
}
