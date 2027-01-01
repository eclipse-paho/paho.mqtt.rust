// connect_options.rs
//
// The set of options for connecting to an MQTT client.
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

//! Connect options for the Paho MQTT Rust client library.
//!
//! This contains the structures to define the options for connecting to the
//! MQTT broker/server.

use crate::{
    Error, Message, Properties, Property, PropertyId, Result, TlsOptions,
    auth::{AuthChallenge, AuthHandler},
};
use paho_mqtt_codec::types::*;
use std::{collections::HashMap, fmt, time::Duration};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// Converts a session expiry to the whole seconds of the Session Expiry
/// Interval, as the codec's `try_push_session_expiry` does: a fraction of a
/// second rounds up, so the session lasts at least as long as asked and a
/// non-zero duration never becomes the 0 that ends it with the connection;
/// anything beyond `u32::MAX` seconds is `u32::MAX`, which the
/// specification defines as never expiring (MQTT-3.1.2.11.2).
pub(crate) fn session_expiry_secs(expiry: Duration) -> u32 {
    let secs = expiry
        .as_secs()
        .saturating_add(u64::from(expiry.subsec_nanos() != 0));
    u32::try_from(secs).unwrap_or(u32::MAX)
}

/// The default keep alive interval for MQTT (TCP) & MQTTS (TLS) connections.
const DEFAULT_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(60);

/// The default keep alive interval for Websocket connections.
const DEFAULT_KEEP_ALIVE_INTERVAL_WS: Duration = Duration::from_secs(45);

/////////////////////////////////////////////////////////////////////////////
// ConnectOptions

/// The options for connecting to an MQTT broker.
///
/// Its `Debug` output leaves out the secrets it may hold, so that options
/// can be logged: the password, the values of the HTTP headers, the user
/// name and password in a proxy URI, the v5 Authentication Data property,
/// and the TLS private key password. It shows only that each is there.
///
/// The type is `#[non_exhaustive]`, so that a field can be added without a
/// breaking change: outside this crate, start from the builder or
/// [`Default`] and set the public fields, rather than writing a struct
/// literal.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[derive(Clone)]
#[non_exhaustive]
pub struct ConnectOptions {
    /// The maximum time that should pass without communications between
    /// the client and server. Resolution in sec.
    pub keep_alive_interval: Duration,
    /// The clean start/session flag.
    pub clean_start: bool,
    /// The maximum number of QoS 1/2 messages that can be in flight at once.
    /// 0, like the default of 65 535, allows as many as the protocol does.
    pub max_inflight: u16,
    /// The Last Will and Testament (LWT) message
    pub will: Option<Message>,
    /// The TLS options
    pub tls: Option<TlsOptions>,
    /// The user name for authentication
    pub user_name: Option<String>,
    /// The password for authentication
    pub password: Option<Vec<u8>>,
    /// The timeout for the connection attempt
    pub timeout: Duration,
    /// The servers to which the client will connect, as URIs.
    pub server_uris: Vec<String>,
    /// The MQTT protocol version for the connection, or `None` for the
    /// client's own: the one it was created with
    /// ([`CreateOptions::mqtt_version`](crate::CreateOptions::mqtt_version)),
    /// or after a successful connect, the version of that connection.
    ///
    /// [`ConnectOptions::new`] and the builder's `new()` leave it `None`;
    /// the `new_v3()` and `new_v5()` constructors, and
    /// `with_mqtt_version()`, choose one.
    pub mqtt_version: Option<MqttVersion>,
    /// Whether the client should automatically reconnect when the connection
    /// is lost.
    pub auto_reconnect: bool,
    /// The minimum retry interval for auto reconnects. Resolution in sec.
    pub min_retry_interval: Duration,
    /// The maximum retry interval for auto reconnects. Resolution in sec.
    pub max_retry_interval: Duration,
    /// The connect properties (MQTT v5 only)
    pub props: Properties,
    /// Handler for an MQTT v5 enhanced-authentication exchange. Required
    /// when [`props`](Self::props) names an `AuthenticationMethod`, and
    /// meaningless without one.
    ///
    /// Skipped by `serde`: a handler is code, not configuration. Options
    /// that name an authentication method therefore fail
    /// [`check`](Self::check) after a round trip until the handler is set
    /// again, which is the mistake being reported, not a new one.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub auth_handler: Option<AuthHandler>,
    /// HTTP headers for websocket connections
    pub http_headers: HashMap<String, String>,
    /// The HTTP proxy for `tcp://` and `ws://` connections, if any.
    /// [`check`](Self::check) refuses `Some` of an empty string; the
    /// builder's setter turns an empty one into `None`.
    pub http_proxy: Option<String>,
    /// The HTTP proxy for `ssl://` and `wss://` connections, if any; as for
    /// [`http_proxy`](Self::http_proxy).
    pub https_proxy: Option<String>,
}

impl ConnectOptions {
    /// Creates a new, default set of connect options.
    ///
    /// They choose no protocol version, so a connect with them uses the
    /// client's; see [`mqtt_version`](Self::mqtt_version).
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a new, default set of connect options for MQTT v3.1.1
    pub fn new_v3() -> Self {
        Self {
            mqtt_version: Some(MqttVersion::V3_1_1),
            ..Self::default()
        }
    }

    /// Creates a new, default set of connect options for MQTT v5
    pub fn new_v5() -> Self {
        Self {
            mqtt_version: Some(MqttVersion::V5),
            ..Self::default()
        }
    }

    /// Creates a new, default set of connect options for connecting over
    /// websockets, which carry a longer keep-alive interval. Like
    /// [`new`](Self::new), they choose no protocol version.
    pub fn new_ws() -> Self {
        Self {
            keep_alive_interval: DEFAULT_KEEP_ALIVE_INTERVAL_WS,
            ..Self::default()
        }
    }

    /// Creates a new, default set of connect options for connecting MQTT v3.1.1
    /// over websockets.
    pub fn new_ws_v3() -> Self {
        Self {
            keep_alive_interval: DEFAULT_KEEP_ALIVE_INTERVAL_WS,
            mqtt_version: Some(MqttVersion::V3_1_1),
            ..Self::default()
        }
    }

    /// Creates a new, default set of connect options for connecting MQTT v5
    /// over websockets.
    pub fn new_ws_v5() -> Self {
        Self {
            keep_alive_interval: DEFAULT_KEEP_ALIVE_INTERVAL_WS,
            ..Self::new_v5()
        }
    }

    /// Creates a new set of connect options for the specified MQTT
    /// protocol version (v3.1, v3.1.1, or v5).
    pub fn with_mqtt_version<V: Into<MqttVersion>>(ver: V) -> Self {
        Self {
            mqtt_version: Some(ver.into()),
            ..Self::default()
        }
    }

    /// The keep-alive interval as the whole seconds a CONNECT packet carries.
    ///
    /// The wire field is a `u16` count of seconds (MQTT §3.1.2.10), so a
    /// fractional part cannot be sent. Zero means keep-alive is disabled.
    /// A non-zero interval shorter than a second rounds **up** to one
    /// second: truncating it to zero would disable keep-alive, the opposite
    /// of what was asked for. Anything longer saturates at `u16::MAX`
    /// seconds, a little over 18 hours.
    pub(crate) fn keep_alive_secs(&self) -> u16 {
        let secs = self.keep_alive_interval.as_secs();
        if self.keep_alive_interval.is_zero() {
            0
        } else {
            secs.clamp(1, u16::MAX as u64) as u16
        }
    }

    /// Checks the Will the way the CONNECT encoder would. Its topic is a
    /// topic name (MQTT-4.7.3-1, §3.1.3.3): not empty, since unlike a
    /// PUBLISH it has no Topic Alias to stand in for it, with no wildcards,
    /// and no NUL (MQTT-1.5.4-2). Its properties must have valid values and
    /// be ones a Will may carry (v5 §3.1.3.2): a Topic Alias or a
    /// Subscription Identifier, say, belongs to a PUBLISH, not a Will.
    fn check_will(will: &Message) -> Result<()> {
        let topic = &will.topic;
        if topic.contains('\0') || paho_mqtt_codec::topic::validate_name(topic).is_err() {
            return Err(Error::InvalidArgument(format!(
                "the Will topic must be a topic name: not empty, with no wildcards \
                 (MQTT-4.7.3-1): {topic:?}"
            )));
        }
        if !will.props.is_valid() {
            return Err(Error::InvalidArgument(
                "the Will properties hold a value the specification does not allow".into(),
            ));
        }
        if will
            .props
            .check_context(paho_mqtt_codec::PropertyContext::Will)
            .is_err()
        {
            return Err(Error::InvalidArgument(
                "the Will properties hold one a Will cannot carry".into(),
            ));
        }
        Ok(())
    }

    /// Checks the options for values that cannot work, so that they can be
    /// tested before connecting. `connect()` makes the same checks, failing
    /// with the same error, before anything is sent.
    ///
    /// The rules that depend on the protocol version are checked only when
    /// the options choose one. `connect()` checks them all, once it has
    /// settled the version with the client's.
    ///
    /// Rules:
    /// - Each server URI must be one the client can parse, as for
    ///   [`CreateOptions::check`](crate::CreateOptions::check), including,
    ///   in a build with a runtime, a transport the build supports.
    /// - If you specify a secure URI ("tls://", "wss://", etc), you must
    ///   supply TLS options.
    /// - No v5 properties in a v3 connection.
    /// - v5 properties, if present, must be valid, and ones a CONNECT may
    ///   carry.
    /// - The Will, if any, must have a topic that is a valid topic name (not
    ///   empty, no wildcards), and properties with valid values that a Will
    ///   may carry.
    /// - Advanced auth must be configured for both client and server.
    /// - With auto-reconnect on, `max_retry_interval` must be at least
    ///   `min_retry_interval`.
    /// - A proxy, if set, must not be an empty string.
    /// - TLS options must pass [`TlsOptions::check`].
    /// - HTTP headers for a WebSocket connection must be valid HTTP. This is
    ///   checked only in a build with a WebSocket feature, since without one
    ///   they are never sent.
    pub fn check(&self) -> Result<()> {
        for uri in &self.server_uris {
            crate::server_uri::check(uri)?;
        }
        if !self.server_uris.is_empty() {
            let uris = &self.server_uris;
            let any_secure = uris.iter().any(|s| crate::is_secure_uri(s));

            if any_secure && !self.has_tls_options() {
                return Err(Error::MissingTlsOptions);
            }
        }
        for (name, proxy) in [
            ("http_proxy", &self.http_proxy),
            ("https_proxy", &self.https_proxy),
        ] {
            if proxy.as_ref().is_some_and(String::is_empty) {
                return Err(Error::InvalidArgument(format!(
                    "{name} is set to an empty string; leave it None for a direct connection"
                )));
            }
        }
        if let Some(tls) = &self.tls {
            tls.check()?;
        }
        // Without a WebSocket transport the headers go nowhere.
        #[cfg(any(feature = "websocket", feature = "smol-websocket"))]
        crate::runtime::ws_util::check_headers(&self.http_headers)?;

        // Only a Will may carry a Will Delay Interval. In the connect
        // properties, where the builder leaves one set with no Will, it would
        // fail the encode as a malformed packet.
        if self.props.contains(PropertyId::WillDelayInterval) {
            return Err(Error::InvalidArgument(
                "a Will Delay Interval needs a Will message; it cannot be a connect property"
                    .into(),
            ));
        }

        // No properties allowed with MQTT v3
        let v3 = self.mqtt_version.is_some_and(|ver| ver < MqttVersion::V5);
        if !self.props.is_empty() && v3 {
            return Err(Error::WrongMqttVersion);
        }

        // The Will's v5 properties (delay interval, expiry, content type, …)
        // travel with it; like connect properties they need a v5 connection.
        if let Some(msg) = &self.will
            && !msg.props.is_empty()
            && v3
        {
            return Err(Error::WrongMqttVersion);
        }

        // An upper retry bound below the lower one has no coherent reading:
        // the backoff starts at the minimum and is then capped at the
        // maximum, so the delay would *shrink* on the first failure. There
        // is nothing to guess at, so say so rather than quietly reordering
        // the two. Only meaningful when reconnecting is enabled.
        if self.auto_reconnect && self.max_retry_interval < self.min_retry_interval {
            return Err(Error::InvalidArgument(
                "max_retry_interval is less than min_retry_interval".into(),
            ));
        }

        // A property the specification does not allow, or one a CONNECT
        // cannot carry (v5 §3.1.2.11), would be refused when the CONNECT is
        // encoded, failing the connect token; `check` is where a
        // configuration mistake is supposed to surface.
        if !self.props.is_valid() {
            return Err(Error::InvalidArgument(
                "the connect properties hold a value the specification does not allow".into(),
            ));
        }
        if self
            .props
            .check_context(paho_mqtt_codec::PacketType::Connect)
            .is_err()
        {
            return Err(Error::InvalidArgument(
                "the connect properties hold one a CONNECT cannot carry".into(),
            ));
        }

        if let Some(will) = &self.will {
            Self::check_will(will)?;
        }

        // Enhanced authentication needs both halves: a method for the broker
        // to run and a handler to answer its challenges. Either alone is a
        // configuration mistake that would otherwise surface as a puzzling
        // refusal from the broker, or as an ignored handler.
        match (
            crate::auth::auth_method(&self.props).is_some(),
            self.auth_handler.is_some(),
        ) {
            (true, false) => Err(Error::InvalidArgument(
                "connect properties name an AuthenticationMethod but no auth handler is set".into(),
            )),
            (false, true) => Err(Error::InvalidArgument(
                "an auth handler is set but the connect properties name no AuthenticationMethod"
                    .into(),
            )),
            _ => Ok(()),
        }
    }

    /// Gets the MQTT protocol version the options ask for, or `None` if
    /// they leave it to the client.
    ///
    /// The options a client returns from
    /// [`AsyncClient::connect_options`](crate::AsyncClient::connect_options)
    /// after a connect always name the version that connect used.
    pub fn mqtt_version(&self) -> Option<MqttVersion> {
        self.mqtt_version
    }

    /// Gets the MQTT protocol version as a raw integer: the protocol level
    /// byte of the CONNECT packet, or 0 if the options leave the version to
    /// the client, as `MQTTVERSION_DEFAULT` did in v1.x.
    pub fn mqtt_version_raw(&self) -> u32 {
        self.mqtt_version.map_or(0, |ver| ver as u32)
    }

    /// Gets the "clean session" setting in the options.
    ///
    /// This is only used in MQTT v3 connections, so it reads `false` for
    /// options that choose v5. For options that choose no version, it is the
    /// flag as set.
    pub fn clean_session(&self) -> bool {
        self.clean_start && self.mqtt_version.is_none_or(|ver| ver < MqttVersion::V5)
    }

    /// This sets the "clean session" behavior for connecting to the server.
    ///
    /// When set to true, this directs the server to throw away any state
    /// related to the client, as determined by the client identifier.
    /// When set to false, the server keeps the state information and
    /// resumes the previous session.
    ///
    /// This is only used in MQTT v3 connections.
    pub fn set_clean_session(&mut self, clean: bool) {
        self.clean_start = clean;
    }

    /// Gets the "clean start" setting in the options.
    ///
    /// This is only used in MQTT v5 connections, so it reads `false` for
    /// options that choose v3. For options that choose no version, it is the
    /// flag as set.
    ///
    /// # Clean start and session expiry
    ///
    /// MQTT v5 replaced v3's single "clean session" flag with two
    /// independent controls, and both matter for whether a session survives:
    ///
    /// - **Clean Start** (this flag) decides what happens to an *existing*
    ///   session at connect time: `true` discards it and starts fresh,
    ///   `false` resumes it if the server still has one.
    /// - **Session Expiry Interval** (the `SessionExpiryInterval` property in
    ///   [`props`](ConnectOptions::props)) decides how long the server keeps
    ///   the session *after* the connection ends, in seconds. It defaults to
    ///   **0**, meaning the session ends with the connection.
    ///
    /// So `clean_start(false)` alone does not give a durable session: with
    /// the default expiry of 0 the server discards the state as soon as the
    /// client disconnects, and the next connect gets
    /// `session_present == false`. To resume across connections, set both —
    /// `clean_start(false)` and a non-zero `SessionExpiryInterval` (0xFFFFFFFF
    /// means "never expire"):
    ///
    /// ```no_run
    /// use paho_mqtt as mqtt;
    /// use mqtt::Property;
    ///
    /// let mut props = mqtt::Properties::new();
    /// // keep my session for an hour
    /// props.push(Property::SessionExpiryInterval(3600));
    ///
    /// let opts = mqtt::ConnectOptionsBuilder::new_v5()
    ///     .clean_start(false)
    ///     .properties(props)
    ///     .finalize();
    /// ```
    ///
    /// A session expiry may also be sent on DISCONNECT (in
    /// [`DisconnectOptions::props`](crate::DisconnectOptions)) to change the
    /// interval agreed at connect time, though it cannot revive a session
    /// that was established with an expiry of 0: `disconnect()` refuses a
    /// non-zero one then, with [`Error::InvalidArgument`], since the server
    /// would not take the DISCONNECT for one (§3.14.2.2.2).
    ///
    /// The client keeps its half of the session by the same rules. When a
    /// connection closes with the interval at 0, its in-flight QoS 1/2
    /// publishes fail with [`Error::SessionNotResumed`](crate::Error) and
    /// nothing of the session is re-sent on a later connection; otherwise
    /// they wait for the next connection to continue the session.
    ///
    /// One rule is deliberately not enforced: MQTT-3.2.2-4 has a client
    /// with no session state close the connection if the server reports
    /// Session Present = 1. Taken literally, that refuses a process that
    /// starts again, without a persistence store, to collect the messages
    /// the server kept for it; the client carries on instead, as Paho C
    /// does.
    ///
    /// The client's own persistence is independent of all this: it stores
    /// in-flight QoS 1/2 messages so they can be re-sent, but only the
    /// server decides whether the *session* (subscriptions, queued messages)
    /// still exists. Check
    /// [`ConnectResponse::session_present`](crate::ConnectResponse) to find
    /// out which happened.
    pub fn clean_start(&self) -> bool {
        self.clean_start && self.mqtt_version.is_none_or(|ver| ver >= MqttVersion::V5)
    }

    /// This sets the "clean start" behavior for connecting to the server.
    ///
    /// When set to true, this directs the server to throw away any state
    /// related to the client, as determined by the client identifier.
    /// When set to false, the server keeps the state information and
    /// resumes the previous session.
    ///
    /// This is only used in MQTT v5 connections.
    pub fn set_clean_start(&mut self, clean: bool) {
        self.clean_start = clean;
    }

    /// Whether the options have TLS options for a secure connection
    pub fn has_tls_options(&self) -> bool {
        self.tls.is_some()
    }

    /// Whether the options have TLS options for a secure connection.
    #[deprecated(since = "2.0.0", note = "renamed to `has_tls_options`")]
    pub fn has_ssl_options(&self) -> bool {
        self.has_tls_options()
    }
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            keep_alive_interval: DEFAULT_KEEP_ALIVE_INTERVAL,
            clean_start: true,
            max_inflight: 65535,
            will: None,
            tls: None,
            user_name: None,
            password: None,
            timeout: Duration::from_secs(30),
            server_uris: Vec::new(),
            mqtt_version: None,
            auto_reconnect: false,
            min_retry_interval: Duration::from_secs(1),
            max_retry_interval: Duration::from_secs(60),
            props: Properties::default(),
            auth_handler: None,
            http_headers: HashMap::new(),
            http_proxy: None,
            https_proxy: None,
        }
    }
}

impl fmt::Debug for ConnectOptions {
    /// Written by hand to keep secrets out of logs; see [`ConnectOptions`].
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Every field is listed, so that a new one is a compile error here
        // until it is decided whether it can hold a secret.
        let Self {
            keep_alive_interval,
            clean_start,
            max_inflight,
            will,
            tls,
            user_name,
            password,
            timeout,
            server_uris,
            mqtt_version,
            auto_reconnect,
            min_retry_interval,
            max_retry_interval,
            props,
            auth_handler,
            http_headers,
            http_proxy,
            https_proxy,
        } = self;
        f.debug_struct("ConnectOptions")
            .field("keep_alive_interval", keep_alive_interval)
            .field("clean_start", clean_start)
            .field("max_inflight", max_inflight)
            .field("will", will)
            .field("tls", tls)
            .field("user_name", user_name)
            .field("password", &password.as_ref().map(|_| Redacted))
            .field("timeout", timeout)
            .field("server_uris", server_uris)
            .field("mqtt_version", mqtt_version)
            .field("auto_reconnect", auto_reconnect)
            .field("min_retry_interval", min_retry_interval)
            .field("max_retry_interval", max_retry_interval)
            .field("props", &RedactedProps(props))
            .field("auth_handler", auth_handler)
            .field(
                "http_headers",
                &http_headers
                    .keys()
                    .map(|k| (k, Redacted))
                    .collect::<HashMap<_, _>>(),
            )
            .field("http_proxy", &http_proxy.as_deref().map(redact_userinfo))
            .field("https_proxy", &https_proxy.as_deref().map(redact_userinfo))
            .finish()
    }
}

/// Stands in for a secret in `Debug` output.
pub(crate) struct Redacted;

impl fmt::Debug for Redacted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Properties as a `Debug` list, with the Authentication Data left out.
struct RedactedProps<'a>(&'a Properties);

impl fmt::Debug for RedactedProps<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use paho_mqtt_codec::Property;
        struct AuthData;
        impl fmt::Debug for AuthData {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_tuple("AuthenticationData")
                    .field(&Redacted)
                    .finish()
            }
        }
        let mut list = f.debug_list();
        for prop in self.0.iter() {
            match prop {
                Property::AuthenticationData(_) => list.entry(&AuthData),
                prop => list.entry(prop),
            };
        }
        list.finish()
    }
}

/// A proxy URI with the user name and password, if any, replaced:
/// `http://user:pass@proxy:3128` becomes `http://<redacted>@proxy:3128`.
///
/// Everything from the scheme to the last `@` is taken as the credentials,
/// as the proxy parser takes it, so that what one treats as a password the
/// other hides, even a password holding an unescaped `/` or `@`.
pub(crate) fn redact_userinfo(uri: &str) -> std::borrow::Cow<'_, str> {
    let start = uri.find("://").map_or(0, |i| i + 3);
    match uri[start..].rfind('@') {
        Some(at) => format!("{}<redacted>{}", &uri[..start], &uri[start + at..]).into(),
        None => uri.into(),
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Builder
/////////////////////////////////////////////////////////////////////////////

/// Builder to create the options to connect to the MQTT server.
///
/// Besides the options, it holds a Will Delay Interval set with
/// [`will_delay`](Self::will_delay), which is put into the Will when the
/// options are built, so that it may be set before or after the Will.
///
/// Its `Debug` output is that of [`ConnectOptions`], which leaves out the
/// password and other secrets, followed by that Will Delay Interval.
#[derive(Default, Clone, Debug)]
pub struct ConnectOptionsBuilder(ConnectOptions, Option<u32>);

impl ConnectOptionsBuilder {
    /// Creates a new `ConnectOptionsBuilder` with the default options, which
    /// choose no protocol version: a connect with them uses the client's, as
    /// set by [`CreateOptions::mqtt_version`](crate::CreateOptions::mqtt_version).
    ///
    /// Use [`new_v3`](Self::new_v3) or [`new_v5`](Self::new_v5) to choose
    /// one. Unlike the v1.x client, nothing later in the builder changes the
    /// version: it is chosen here, or with
    /// [`with_mqtt_version`](Self::with_mqtt_version).
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a new `ConnectOptionsBuilder` for MQTT v3.1.1, whatever the
    /// client's version.
    pub fn new_v3() -> Self {
        Self(ConnectOptions::new_v3(), None)
    }

    /// Creates a new `ConnectOptionsBuilder` for MQTT v5, whatever the
    /// client's version.
    pub fn new_v5() -> Self {
        Self(ConnectOptions::new_v5(), None)
    }

    /// Creates a new `ConnectOptionsBuilder` for connecting over websockets,
    /// with the longer keep-alive interval those need. Like
    /// [`new`](Self::new), it chooses no protocol version; see
    /// [`new_ws_v3`](Self::new_ws_v3) and [`new_ws_v5`](Self::new_ws_v5).
    pub fn new_ws() -> Self {
        Self(ConnectOptions::new_ws(), None)
    }

    /// Creates a new `ConnectOptionsBuilder` for connecting to MQTT v3.1.1
    /// over websockets.
    pub fn new_ws_v3() -> Self {
        Self(ConnectOptions::new_ws_v3(), None)
    }

    /// Creates a new `ConnectOptionsBuilder` for connecting to MQTT v5
    /// over websockets.
    pub fn new_ws_v5() -> Self {
        Self(ConnectOptions::new_ws_v5(), None)
    }

    /// Creates a new set of `ConnectOptionsBuilder` for the specified MQTT
    /// protocol version.
    ///
    /// Note that this will initialize the options with the requested version,
    /// even if it's not currently known. The server will likely reject a
    /// request with a bad protocol version, however.
    pub fn with_mqtt_version<V>(ver: V) -> Self
    where
        V: Into<MqttVersion>,
    {
        Self(ConnectOptions::with_mqtt_version(ver), None)
    }

    /// Sets the keep alive interval for the client session.
    ///
    /// The protocol carries this as a whole number of seconds, so the
    /// interval is rounded: a fractional part is dropped, and a non-zero
    /// interval shorter than a second becomes one second rather than zero,
    /// which would switch keep-alive off instead of speeding it up. An
    /// interval over `u16::MAX` seconds saturates there.
    ///
    /// `Duration::ZERO` **disables** keep-alive: no PINGREQ is sent and the
    /// server is told not to expect one. Note that v1.x of this library
    /// clamped zero to one second, so it had no way to turn keep-alive off.
    ///
    /// # Arguments
    ///
    /// `keep_alive_interval` The maximum time that should pass without
    ///                       communication between the client and server.
    ///                       This has a resolution in seconds.
    pub fn keep_alive_interval(&mut self, keep_alive_interval: Duration) -> &mut Self {
        self.0.keep_alive_interval = keep_alive_interval;
        self
    }

    /// Sets the 'clean session' flag to send to the broker.
    ///
    /// This is v3's name for the flag that v5 calls 'clean start', and both
    /// setters write the same field, so either spelling works on either
    /// version. Unlike the v1.x client, **this does not change the protocol
    /// version**: choose that with the constructor or
    /// [`with_mqtt_version`](Self::with_mqtt_version).
    ///
    /// The two getters are version-filtered views of the one flag, so on a v5
    /// connection [`ConnectOptions::clean_session`] reads `false` however the
    /// flag was set, and on v3 [`ConnectOptions::clean_start`] does.
    ///
    /// # Arguments
    ///
    /// `clean` Whether the broker should remove any previously-stored
    ///         information for this client.
    pub fn clean_session(&mut self, clean: bool) -> &mut Self {
        self.0.clean_start = clean;
        self
    }

    /// Sets the 'clean start' flag to send to the broker.
    ///
    /// This is v5's name for the flag that v3 calls 'clean session', and both
    /// setters write the same field, so either spelling works on either
    /// version. Unlike the v1.x client, **this does not change the protocol
    /// version**: choose that with the constructor or
    /// [`with_mqtt_version`](Self::with_mqtt_version).
    ///
    /// On v5, a clean start alone does not keep the session from outliving
    /// the connection; see [`ConnectOptions::clean_start`] for how it and the
    /// Session Expiry Interval decide that together.
    ///
    /// # Arguments
    ///
    /// `clean` Whether the broker should remove any previously-stored
    ///         information for this client.
    pub fn clean_start(&mut self, clean: bool) -> &mut Self {
        self.0.clean_start = clean;
        self
    }

    /// Sets the maximum number of in-flight messages that can be
    /// simultaneously handled by this client.
    ///
    /// Publishes beyond the limit wait in the client until earlier ones are
    /// acknowledged. With MQTT v5 the server's Receive Maximum narrows the
    /// limit further.
    ///
    /// The protocol itself caps it: every QoS 1/2 message in flight holds a
    /// 16-bit packet identifier, and 0 is reserved, so no more than 65 535
    /// can be outstanding (fewer while subscribe and unsubscribe requests
    /// hold identifiers too). 0, like the default of 65 535, means that many.
    ///
    /// # Arguments
    ///
    /// `max_inflight` The maximum number of messages that can be in-flight
    ///                at any given time with this client.
    pub fn max_inflight(&mut self, max_inflight: u16) -> &mut Self {
        self.0.max_inflight = max_inflight;
        self
    }

    /// Sets the LWT message for the connection.
    ///
    /// # Arguments
    ///
    /// `will` The LWT options for the connection.
    pub fn will_message<M>(&mut self, will: M) -> &mut Self
    where
        M: Into<Option<Message>>,
    {
        self.0.will = will.into();
        self
    }

    /// Sets how long the server waits, after the connection is lost, before
    /// it publishes the Will: the v5 Will Delay Interval, in the Will's
    /// properties.
    ///
    /// A client that reconnects within the delay, to the same session,
    /// stops the Will being sent, so a brief network drop does not announce
    /// the client as gone. The server publishes the Will when the delay
    /// passes or the session ends, whichever comes first, so a delay longer
    /// than the [session expiry](Self::session_expiry) has the effect of the
    /// session expiry.
    ///
    /// The property carries whole seconds, so a fractional second is rounded
    /// up, and a duration of more than `u32::MAX` seconds, up to and
    /// including [`Duration::MAX`], is sent as `u32::MAX`. `Duration::ZERO`,
    /// like leaving the property out, publishes the Will at once.
    ///
    /// The delay is held by the builder and put into the Will when the
    /// options are built, replacing any Will Delay Interval in the Will's own
    /// properties, so it may be set before or after
    /// [`will_message`](Self::will_message). It needs a Will: without one,
    /// the connect fails with [`Error::InvalidArgument`]. It is MQTT v5
    /// only: on a v3 connection the connect fails with
    /// [`Error::WrongMqttVersion`].
    pub fn will_delay(&mut self, delay: Duration) -> &mut Self {
        let secs = delay
            .as_secs()
            .saturating_add(u64::from(delay.subsec_nanos() != 0));
        self.will_delay_interval(u32::try_from(secs).unwrap_or(u32::MAX))
    }

    /// Sets how long the server waits, after the connection is lost, before
    /// it publishes the Will, in seconds: the v5 Will Delay Interval.
    ///
    /// Zero publishes the Will at once. As with
    /// [`will_delay`](Self::will_delay), it may be set before or after
    /// [`will_message`](Self::will_message), needs a Will, and is MQTT v5
    /// only.
    pub fn will_delay_interval(&mut self, secs: u32) -> &mut Self {
        self.1 = Some(secs);
        self
    }

    /// Sets the TLS options for the connection.
    ///
    /// # Arguments
    ///
    /// `tls` The TLS options for the connection.
    pub fn tls_options<S>(&mut self, tls: S) -> &mut Self
    where
        S: Into<Option<TlsOptions>>,
    {
        self.0.tls = tls.into();
        self
    }

    /// Sets the TLS options for the connection.
    ///
    /// The v1.x name of [`tls_options()`](Self::tls_options).
    #[deprecated(since = "2.0.0", note = "renamed to `tls_options`")]
    pub fn ssl_options(&mut self, ssl: TlsOptions) -> &mut Self {
        self.tls_options(ssl)
    }

    /// Sets the user name for authentication with the broker.
    /// This works with the password.
    ///
    /// # Arguments
    ///
    /// `user_name` The user name to send to the broker.
    ///
    pub fn user_name<S>(&mut self, user_name: S) -> &mut Self
    where
        S: Into<String>,
    {
        self.0.user_name = Some(user_name.into());
        self
    }

    /// Clears the user name.
    /// This sets the option to `None`
    pub fn clear_user_name(&mut self) -> &mut Self {
        self.0.user_name = None;
        self
    }

    /// Sets the password for authentication with the broker.
    /// This works with the user name.
    ///
    /// # Arguments
    ///
    /// `password` The password to send to the broker.
    ///
    pub fn password<P>(&mut self, password: P) -> &mut Self
    where
        P: Into<Vec<u8>>,
    {
        self.0.password = Some(password.into());
        self
    }

    /// Clear the password.
    /// This sets the option to `None`
    pub fn clear_password(&mut self) -> &mut Self {
        self.0.password = None;
        self
    }

    /// Sets the user name and password for authentication with the broker.
    ///
    /// # Arguments
    ///
    /// `user_name` The user name to send to the broker.
    /// `password` The password to send to the broker.
    ///
    pub fn user_name_password<S, P>(&mut self, user_name: S, password: P) -> &mut Self
    where
        S: Into<String>,
        P: Into<Vec<u8>>,
    {
        self.0.user_name = Some(user_name.into());
        self.0.password = Some(password.into());
        self
    }

    /// Clears the user name and password.
    /// This sets both options to `None`
    pub fn clear_user_name_password(&mut self) -> &mut Self {
        self.0.user_name = None;
        self.0.password = None;
        self
    }

    /// Sets the time interval to allow the connection to complete.
    ///
    /// This is a timer the client runs itself, so the interval is used as
    /// given, to whatever resolution the runtime provides; sub-second
    /// timeouts work. The default is 30 seconds.
    ///
    /// `Duration::ZERO` **disables** the timeout: the attempt then takes as
    /// long as the transport takes, which for a server that accepts the
    /// connection and then goes quiet during a TLS handshake may be
    /// indefinitely. It is the only way to opt out of a deadline, so it is
    /// passed through rather than overridden — note that v1.x of this
    /// library clamped zero to one second.
    ///
    /// # Arguments
    ///
    /// `timeout` The time interval to allow the connection to complete.
    ///
    pub fn connect_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.0.timeout = timeout;
        self
    }

    /// Specify the servers to which the client will connect.
    ///
    /// # Arguments
    ///
    /// `server_uris` The addresses of the brokers to which this client
    ///               should connect.
    //
    pub fn server_uris<T>(&mut self, server_uris: &[T]) -> &mut Self
    where
        T: AsRef<str>,
    {
        self.0.server_uris = server_uris
            .iter()
            .map(|s| String::from(s.as_ref()))
            .collect();
        self
    }

    /// Sets the client to automatically reconnect if the connection is lost.
    ///
    /// The first retry waits `min_retry_interval`, and each failed retry
    /// doubles the wait until it reaches `max_retry_interval`, where it
    /// stays. A successful connection resets it. These are the client's own
    /// timers, so sub-second intervals work.
    ///
    /// A `min_retry_interval` of `Duration::ZERO` means the first retry
    /// waits for nothing; the backoff then starts at 100 ms rather than
    /// staying at zero, since a doubling sequence cannot climb out of zero
    /// and the client would otherwise retry without pause for as long as
    /// the broker stayed down.
    ///
    /// A `max_retry_interval` below `min_retry_interval` is rejected, by
    /// [`ConnectOptions::check`] and so by `connect()`: the delay would
    /// shrink on the first failure, and there is no sensible way to guess
    /// which of the two was meant.
    ///
    /// # Arguments
    ///
    /// `min_retry_interval` The minimum retry interval. Doubled on each
    ///                      failed retry.
    /// `max_retry_interval` The maximum retry interval. Doubling stops here
    ///                      on failed retries.
    pub fn automatic_reconnect(
        &mut self,
        min_retry_interval: Duration,
        max_retry_interval: Duration,
    ) -> &mut Self {
        self.0.auto_reconnect = true;
        self.0.min_retry_interval = min_retry_interval;
        self.0.max_retry_interval = max_retry_interval;
        self
    }

    /// Sets the handler for an MQTT v5 enhanced-authentication exchange.
    ///
    /// The connect properties must also name an `AuthenticationMethod`; see
    /// [`AuthHandler`] for the whole picture and an example.
    pub fn auth_handler<F>(&mut self, handler: F) -> &mut Self
    where
        F: Fn(&AuthChallenge<'_>) -> Result<Vec<u8>> + Send + Sync + 'static,
    {
        self.0.auth_handler = Some(AuthHandler::new(handler));
        self
    }

    /// Sets the collection of properties for the connections.
    ///
    /// This replaces the whole collection, including any property a named
    /// setter has set. To merge properties into those already set instead,
    /// use [`insert_properties`](Self::insert_properties).
    ///
    /// Properties are MQTT v5 only, and — unlike the v1.x client — setting
    /// them does not switch the options to v5. A non-empty collection on a v3
    /// connection fails the connect token with
    /// [`Error::WrongMqttVersion`] rather than
    /// being dropped on the way to the broker.
    ///
    /// # Arguments
    ///
    /// `props` The collection of properties to include with the connect
    /// message: anything that converts into [`Properties`] — a collection,
    /// `None` or `Some`, a [`PropertiesBuilder`](crate::PropertiesBuilder)
    /// without `finalize()`, or a `Vec`, array or slice of
    /// [`Property`]. `None` clears them.
    pub fn properties<P>(&mut self, props: P) -> &mut Self
    where
        P: Into<Properties>,
    {
        self.0.props = props.into();
        self
    }

    /// Merges `props` into the properties already set, rather than
    /// replacing them as [`properties`](Self::properties) does.
    ///
    /// Each property is added with
    /// [`Properties::insert`](crate::Properties::insert): one that may
    /// appear only once replaces any already there with the same
    /// identifier, in its place, and a user property is added after those
    /// already set. So, unlike `properties()`, it can come after the named
    /// property setters without losing what they set.
    ///
    /// `props` takes what [`properties`](Self::properties) does. Like every
    /// connect property, these are MQTT v5 only.
    pub fn insert_properties<P>(&mut self, props: P) -> &mut Self
    where
        P: Into<Properties>,
    {
        for prop in props.into() {
            self.0.props.insert(prop);
        }
        self
    }

    /// Sets how long the server keeps the session after the connection
    /// closes: the v5 Session Expiry Interval, in the connect properties.
    ///
    /// The property carries whole seconds, so a fractional second is rounded
    /// up. A duration of more than `u32::MAX` seconds (about 136 years), up
    /// to and including [`Duration::MAX`], is sent as `u32::MAX`, which the
    /// specification defines as a session that never expires.
    /// `Duration::ZERO`, like leaving the property out, ends the session
    /// with the connection.
    ///
    /// This replaces any Session Expiry Interval already in the connect
    /// properties. [`properties`](Self::properties) replaces the whole
    /// collection, so call this after it. Like every connect property, it is
    /// MQTT v5 only: on a v3 connection the connect fails with
    /// [`Error::WrongMqttVersion`]. A v3 session is kept or not by
    /// [`clean_session`](Self::clean_session) alone.
    pub fn session_expiry(&mut self, expiry: Duration) -> &mut Self {
        self.session_expiry_interval(session_expiry_secs(expiry))
    }

    /// Sets how long the server keeps the session after the connection
    /// closes, in seconds: the v5 Session Expiry Interval, in the connect
    /// properties.
    ///
    /// Zero, like leaving the property out, ends the session with the
    /// connection; `u32::MAX` is a session that never expires. As with
    /// [`session_expiry`](Self::session_expiry), this replaces any Session
    /// Expiry Interval already in the connect properties, should be called
    /// after [`properties`](Self::properties), and is MQTT v5 only.
    pub fn session_expiry_interval(&mut self, secs: u32) -> &mut Self {
        self.0.props.insert(Property::SessionExpiryInterval(secs));
        self
    }

    /// Sets the session expiry to a number of minutes.
    ///
    /// The same as [`session_expiry_interval`](Self::session_expiry_interval)
    /// with `minutes * 60` seconds, saturating at `u32::MAX`, a session that
    /// never expires.
    pub fn session_expiry_minutes(&mut self, minutes: u32) -> &mut Self {
        self.session_expiry_interval(minutes.saturating_mul(60))
    }

    /// Sets the session expiry to a number of hours.
    ///
    /// The same as [`session_expiry_interval`](Self::session_expiry_interval)
    /// with `hours * 3600` seconds, saturating at `u32::MAX`, a session that
    /// never expires.
    pub fn session_expiry_hours(&mut self, hours: u32) -> &mut Self {
        self.session_expiry_interval(hours.saturating_mul(3600))
    }

    /// Sets the session expiry to a number of days.
    ///
    /// The same as [`session_expiry_interval`](Self::session_expiry_interval)
    /// with `days * 86_400` seconds, saturating at `u32::MAX`, a session that
    /// never expires.
    pub fn session_expiry_days(&mut self, days: u32) -> &mut Self {
        self.session_expiry_interval(days.saturating_mul(86_400))
    }

    /// Sets how many QoS 1 and 2 messages the server may send this client
    /// before it has acknowledged them: the v5 Receive Maximum.
    ///
    /// The client enforces it: a server that goes over it is disconnected
    /// with Receive Maximum Exceeded. Without it the limit is 65,535. This
    /// is the inbound limit; [`max_inflight`](Self::max_inflight) is the
    /// outbound one. Zero is not allowed, and fails the connect with
    /// [`Error::InvalidArgument`].
    ///
    /// Like the other connect property setters, this replaces a value
    /// already set, should be called after [`properties`](Self::properties),
    /// which replaces the whole collection, and is MQTT v5 only: on a v3
    /// connection the connect fails with [`Error::WrongMqttVersion`].
    pub fn receive_maximum(&mut self, max: u16) -> &mut Self {
        self.0.props.insert(Property::ReceiveMaximum(max));
        self
    }

    /// Sets the largest packet, in bytes, the client will accept from the
    /// server: the v5 Maximum Packet Size.
    ///
    /// The client enforces it, refusing a larger packet before buffering
    /// its body, and the server must not send one. Without it the limit is
    /// the protocol's own, 268,435,460 bytes. Zero is not allowed, and fails
    /// the connect with [`Error::InvalidArgument`]. See
    /// [`receive_maximum`](Self::receive_maximum) for what the connect
    /// property setters have in common.
    pub fn maximum_packet_size(&mut self, max: u32) -> &mut Self {
        self.0.props.insert(Property::MaximumPacketSize(max));
        self
    }

    /// Sets the highest topic alias the server may use when sending to this
    /// client: the v5 Topic Alias Maximum.
    ///
    /// The client resolves the aliases the server sends, up to this many.
    /// Without it, or with zero, the server may send none. This is the
    /// inbound limit; the server's, for what the client sends, is
    /// [`ConnectResponse::topic_alias_maximum`](crate::ConnectResponse::topic_alias_maximum).
    /// See [`receive_maximum`](Self::receive_maximum) for what the connect
    /// property setters have in common.
    pub fn topic_alias_maximum(&mut self, max: u16) -> &mut Self {
        self.0.props.insert(Property::TopicAliasMaximum(max));
        self
    }

    /// Sets whether the server may send a Reason String or User Properties
    /// when something fails: the v5 Request Problem Information.
    ///
    /// The default, without it, is `true`. With `false` the server may put
    /// them only on a PUBLISH, CONNACK or DISCONNECT, and the client treats
    /// them anywhere else as a protocol error. See
    /// [`receive_maximum`](Self::receive_maximum) for what the connect
    /// property setters have in common.
    pub fn request_problem_info(&mut self, request: bool) -> &mut Self {
        self.0
            .props
            .insert(Property::RequestProblemInformation(u8::from(request)));
        self
    }

    /// Sets whether the client asks the server for Response Information,
    /// the base of a response topic, in the CONNACK: the v5 Request Response
    /// Information.
    ///
    /// The default, without it, is `false`. The server may decline. Its
    /// answer, if any, is
    /// [`ConnectResponse::response_information`](crate::ConnectResponse::response_information).
    /// See [`receive_maximum`](Self::receive_maximum) for what the connect
    /// property setters have in common.
    pub fn request_response_info(&mut self, request: bool) -> &mut Self {
        self.0
            .props
            .insert(Property::RequestResponseInformation(u8::from(request)));
        self
    }

    /// Adds a user property to the CONNECT, a name-value pair the
    /// application defines.
    ///
    /// Unlike the other connect property setters this adds rather than
    /// replaces: user properties may repeat, even with the same name, and
    /// are kept in order. It is MQTT v5 only, and should be called after
    /// [`properties`](Self::properties), which replaces the whole
    /// collection. To replace the value of one already set instead, use
    /// [`insert_user`](Self::insert_user).
    pub fn user_property<K, V>(&mut self, key: K, val: V) -> &mut Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.0.props.push_user(key, val);
        self
    }

    /// Sets a user property to the CONNECT, replacing the value of one with the same
    /// key.
    ///
    /// If a user property with `key` is already set, its value is replaced
    /// in place; if not, `(key, val)` is added, as by
    /// [`user_property`](Self::user_property). If more than one with `key`
    /// is set, only the first is replaced. See
    /// [`Properties::insert_user`](crate::Properties::insert_user). It is
    /// MQTT v5 only, and should be called after
    /// [`properties`](Self::properties), which replaces the whole
    /// collection.
    pub fn insert_user<K, V>(&mut self, key: K, val: V) -> &mut Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.0.props.insert_user(key, val);
        self
    }

    /// Sets the additional HTTP headers that will be sent in the
    /// WebSocket opening handshake.
    ///
    /// `connect()` fails with [`Error::InvalidArgument`] if a name or value
    /// is not one HTTP allows (a space in a name, a line break in a value).
    pub fn http_headers(&mut self, headers: HashMap<String, String>) -> &mut Self {
        self.0.http_headers = headers;
        self
    }

    /// Sets the additional HTTP headers that will be sent in the
    /// WebSocket opening handshake.
    pub fn http_headers_from_coll<N, V>(&mut self, headers: &[(N, V)]) -> &mut Self
    where
        N: AsRef<str>,
        V: AsRef<str>,
    {
        let mut hdrs = HashMap::new();
        for (n, v) in headers {
            hdrs.insert(n.as_ref().into(), v.as_ref().into());
        }
        self.http_headers(hdrs)
    }

    /// Sets the HTTP proxy for unencrypted connections: `tcp://` (and
    /// `mqtt://`) and `ws://`, as in v1.x.
    ///
    /// The client asks the proxy with an HTTP `CONNECT` for a tunnel to the
    /// broker, and speaks MQTT, or upgrades to a WebSocket, inside it.
    /// Encrypted connections use [`https_proxy`](Self::https_proxy)
    /// instead, and a `unix://` connection none. Environment variables such
    /// as `http_proxy` are not read.
    ///
    /// # Arguments
    ///
    /// `proxy` The HTTP proxy, as `http://user:password@host:port`, the
    /// credentials and port optional; the port is 8080 if not given.
    /// Characters the user name or password cannot hold in a URI, such as
    /// `@` or `:`, are percent-encoded (`%40`, `%3A`), and are decoded
    /// before they are sent to the proxy.
    ///
    /// `connect()` fails with [`Error::InvalidArgument`]
    /// if this cannot be parsed as a proxy URI, and with [`Error::Proxy`]
    /// if the proxy refuses the tunnel.
    ///
    pub fn http_proxy<S>(&mut self, proxy: S) -> &mut Self
    where
        S: Into<String>,
    {
        let proxy = proxy.into();
        self.0.http_proxy = (!proxy.is_empty()).then_some(proxy);
        self
    }

    /// Sets the HTTP proxy for encrypted connections: `ssl://` (and
    /// `mqtts://`, `tls://`) and `wss://`, as in v1.x.
    ///
    /// The tunnel is opened as for [`http_proxy`](Self::http_proxy), and
    /// the TLS handshake runs inside it, end to end with the broker: the
    /// proxy sees only encrypted bytes, and the broker's certificate is
    /// verified as on a direct connection. The proxy itself is reached over
    /// plain HTTP, as the URI's `http://` says.
    ///
    /// # Arguments
    ///
    /// `proxy` The proxy, in the same form as for
    /// [`http_proxy`](Self::http_proxy).
    ///
    /// `connect()` fails with [`Error::InvalidArgument`]
    /// if this cannot be parsed as a proxy URI, and with [`Error::Proxy`]
    /// if the proxy refuses the tunnel.
    ///
    pub fn https_proxy<S>(&mut self, proxy: S) -> &mut Self
    where
        S: Into<String>,
    {
        let proxy = proxy.into();
        self.0.https_proxy = (!proxy.is_empty()).then_some(proxy);
        self
    }

    /// Puts a Will Delay Interval set on the builder into the Will.
    ///
    /// With no Will it goes into the connect properties instead, where it
    /// does not belong, so that [`ConnectOptions::check`] reports the
    /// mistake when the connect is made rather than the delay being lost.
    fn build(mut opts: ConnectOptions, will_delay: Option<u32>) -> ConnectOptions {
        if let Some(secs) = will_delay {
            let props = match &mut opts.will {
                Some(will) => &mut will.props,
                None => &mut opts.props,
            };
            props.insert(Property::WillDelayInterval(secs));
        }
        opts
    }

    /// Finalize the builder to create the connect options.
    pub fn finalize(&self) -> ConnectOptions {
        Self::build(self.0.clone(), self.1)
    }

    /// Takes the connect options out of the builder, leaving it in its default
    /// state.
    ///
    /// The options are those [`finalize`](Self::finalize) would return, but
    /// moved rather than copied. The builder can be used again, starting from
    /// the defaults.
    ///
    /// That includes the protocol version: a builder made with
    /// [`new_v5`](Self::new_v5), say, goes back to choosing none, as from
    /// [`new`](Self::new). A Will Delay Interval set on the builder goes into
    /// the Will, as with `finalize`, and is cleared from the builder.
    pub fn take(&mut self) -> ConnectOptions {
        std::mem::take(self).into()
    }
}

/// Takes the options a builder holds, the same as
/// [`ConnectOptionsBuilder::finalize`] but without the copy.
impl From<ConnectOptionsBuilder> for ConnectOptions {
    fn from(builder: ConnectOptionsBuilder) -> Self {
        ConnectOptionsBuilder::build(builder.0, builder.1)
    }
}

/// Copies out the options a builder holds, the same as
/// [`ConnectOptionsBuilder::finalize`].
///
/// The builder's setters return `&mut ConnectOptionsBuilder`, so this is the
/// conversion a chain of them reaches.
impl From<&mut ConnectOptionsBuilder> for ConnectOptions {
    fn from(builder: &mut ConnectOptionsBuilder) -> Self {
        builder.finalize()
    }
}

/// Lets a chain of the builder's setters stand in for the optional options
/// that `connect()` takes, on the async and the blocking client, without
/// `finalize()`:
/// `cli.connect(ConnectOptionsBuilder::new_v5().session_expiry_hours(1))`.
///
/// `Into` does not chain, so the impl above does not reach
/// `Option<ConnectOptions>` on its own.
impl From<&mut ConnectOptionsBuilder> for Option<ConnectOptions> {
    fn from(builder: &mut ConnectOptionsBuilder) -> Self {
        Some(builder.finalize())
    }
}

/// Lets a builder be given by value for the optional options that
/// `connect()` takes, on the async and the blocking client: one held in a
/// variable, `cli.connect(builder)`, which moves rather than copies, or one
/// with no setters called, `cli.connect(ConnectOptionsBuilder::new_v5())`.
///
/// It builds the options as [`finalize`](ConnectOptionsBuilder::finalize)
/// does, so a Will Delay Interval set on the builder goes into the Will.
impl From<ConnectOptionsBuilder> for Option<ConnectOptions> {
    fn from(builder: ConnectOptionsBuilder) -> Self {
        Some(builder.into())
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Property, QoS1, TlsOptionsBuilder};

    const NAME: &str = "some-random-name";
    const PSWD: &str = "some-random-password";

    fn assert_implements_send<T: Send>() {}
    fn assert_implements_sync<T: Sync>() {}

    /// `Debug` output shows that each secret is set, never what it is, so
    /// that options can be logged.
    #[test]
    fn test_debug_hides_secrets() {
        let mut props = Properties::new();
        props.push(Property::AuthenticationMethod("SCRAM-SHA-256".into()));
        props.push(Property::AuthenticationData("auth-data-secret".into()));
        props.push(Property::SessionExpiryInterval(30));
        let opts = ConnectOptionsBuilder::new_v5()
            .user_name_password(NAME, PSWD)
            .properties(props)
            .http_headers_from_coll(&[("Authorization", "Bearer header-secret")])
            .http_proxy("http://proxy-user:proxy-secret@proxy.example:3128")
            .https_proxy("proxy-user:tls-proxy-secret@proxy.example:3129")
            .tls_options(
                TlsOptionsBuilder::new()
                    .key_store("/client.pem")
                    .private_key("/client.key")
                    .private_key_password("key-secret")
                    .finalize(),
            )
            .finalize();
        let dbg = format!("{opts:?}");
        for secret in [
            PSWD,
            "auth-data-secret",
            "header-secret",
            "proxy-secret",
            "tls-proxy-secret",
            "proxy-user",
            "key-secret",
        ] {
            assert!(!dbg.contains(secret), "{secret:?} in {dbg}");
        }
        // What isn't secret is still there, so the output stays useful.
        for shown in [
            NAME,
            "SCRAM-SHA-256",
            "SessionExpiryInterval(30)",
            "AuthenticationData(<redacted>)",
            "\"Authorization\": <redacted>",
            "http://<redacted>@proxy.example:3128",
            "<redacted>@proxy.example:3129",
            "password: Some(<redacted>)",
            "private_key_password: Some(<redacted>)",
            "\"/client.key\"",
        ] {
            assert!(dbg.contains(shown), "{shown:?} not in {dbg}");
        }

        let dbg = format!("{:?}", ConnectOptions::new());
        assert!(dbg.contains("password: None"), "{dbg}");
        assert!(dbg.contains("http_proxy: None"), "{dbg}");

        // An unset key password shows as `None`, so a log tells the two apart.
        let dbg = format!("{:?}", TlsOptions::default());
        assert!(dbg.contains("private_key_password: None"), "{dbg}");
    }

    #[test]
    fn test_redact_userinfo() {
        for (uri, want) in [
            ("", ""),
            ("proxy:3128", "proxy:3128"),
            ("http://proxy:3128", "http://proxy:3128"),
            ("http://u:p@proxy:3128", "http://<redacted>@proxy:3128"),
            ("u:p@proxy:3128", "<redacted>@proxy:3128"),
            // A password may hold an `@`; the last one ends it.
            ("http://u:p@ss@proxy", "http://<redacted>@proxy"),
            // Or a `/`, which a proxy URI has no path to confuse with.
            ("http://u:p/ss@proxy:3128", "http://<redacted>@proxy:3128"),
            ("http://u:p@proxy:3128/", "http://<redacted>@proxy:3128/"),
        ] {
            assert_eq!(redact_userinfo(uri), want, "{uri}");
        }
    }

    #[test]
    fn test_new_versions() {
        // new() leaves the version to the client, so both getters report
        // the flag.
        for opts in [
            ConnectOptions::new(),
            ConnectOptions::new_ws(),
            ConnectOptionsBuilder::new().finalize(),
            ConnectOptionsBuilder::new_ws().finalize(),
        ] {
            assert_eq!(None, opts.mqtt_version());
            assert_eq!(0, opts.mqtt_version_raw());
            assert!(opts.clean_session());
            assert!(opts.clean_start());
        }

        // new_v3() explicitly selects v3.1.1: clean session, no clean start
        let opts = ConnectOptions::new_v3();
        assert_eq!(Some(MqttVersion::V3_1_1), opts.mqtt_version());
        assert_eq!(4, opts.mqtt_version_raw());
        assert!(opts.clean_session());
        assert!(!opts.clean_start());

        // new_v5() explicitly selects v5: clean start, no clean session
        let opts = ConnectOptions::new_v5();
        assert_eq!(Some(MqttVersion::V5), opts.mqtt_version());
        assert_eq!(5, opts.mqtt_version_raw());
        assert!(!opts.clean_session());
        assert!(opts.clean_start());
    }

    /// An empty proxy is `None` from the builder, and refused by `check` if
    /// written into the field directly.
    #[test]
    fn test_empty_proxy_is_none_and_refused() {
        let opts = ConnectOptionsBuilder::new()
            .http_proxy("")
            .https_proxy("")
            .finalize();
        assert_eq!(opts.http_proxy, None);
        assert_eq!(opts.https_proxy, None);
        assert!(opts.check().is_ok());

        let opts = ConnectOptionsBuilder::new()
            .http_proxy("http://proxy:3128")
            .finalize();
        assert_eq!(opts.http_proxy.as_deref(), Some("http://proxy:3128"));

        for https in [false, true] {
            let mut opts = ConnectOptions::new();
            if https {
                opts.https_proxy = Some(String::new());
            } else {
                opts.http_proxy = Some(String::new());
            }
            let name = if https { "https_proxy" } else { "http_proxy" };
            assert!(
                matches!(opts.check(), Err(Error::InvalidArgument(ref m)) if m.contains(name)),
                "{name}"
            );
        }
    }

    // Each server URI must parse; a bad one fails the check, as it would
    // the connect.
    #[test]
    fn test_check_server_uris() {
        let opts = ConnectOptionsBuilder::new()
            .server_uris(&["tcp://a:1883", "mqtt://[::1]"])
            .finalize();
        assert!(opts.check().is_ok());
        for bad in ["tcp://a:notaport", "tcp://user@a", "tcp://a/path"] {
            let opts = ConnectOptionsBuilder::new()
                .server_uris(&["tcp://a:1883", bad])
                .finalize();
            assert!(
                matches!(opts.check(), Err(Error::InvalidArgument(_))),
                "{bad}"
            );
        }
    }

    // Options that choose no version can't be checked against one, so
    // `check` leaves the version rules to `connect()`, which settles it
    // first. Options that choose v3 are checked as before.
    #[test]
    fn test_check_without_a_version() {
        let will = Message::new("t", "gone", crate::QoS1);
        let mut will_v5 = will.clone();
        will_v5.props.push_message_expiry_interval(60);

        let opts = ConnectOptionsBuilder::new()
            .session_expiry_hours(1)
            .will_message(will_v5.clone())
            .finalize();
        assert!(opts.check().is_ok());

        let opts = ConnectOptionsBuilder::new_v3()
            .session_expiry_hours(1)
            .finalize();
        assert!(matches!(opts.check(), Err(Error::WrongMqttVersion)));
        let opts = ConnectOptionsBuilder::new_v3()
            .will_message(will_v5)
            .finalize();
        assert!(matches!(opts.check(), Err(Error::WrongMqttVersion)));
    }

    #[test]
    fn test_with_mqtt_version_stores_requested_version() {
        for ver in [MqttVersion::V3_1, MqttVersion::V3_1_1, MqttVersion::V5] {
            assert_eq!(
                ConnectOptions::with_mqtt_version(ver).mqtt_version(),
                Some(ver)
            );
            assert_eq!(
                ConnectOptionsBuilder::with_mqtt_version(ver)
                    .finalize()
                    .mqtt_version(),
                Some(ver)
            );
        }
    }

    // Determine that the options can be sent across threads.
    // As long as it compiles, this indicates that ConnectOptions
    // implements the traits.
    #[test]
    fn test_send() {
        assert_implements_send::<ConnectOptions>();
        assert_implements_sync::<ConnectOptions>();
    }

    #[test]
    fn test_set_and_clear() {
        let msg = Message::new("lwt", "disconnected", QoS1);
        let ssl = TlsOptions::default();

        // user_name: set then clear
        let opts = ConnectOptionsBuilder::new().user_name(NAME).finalize();
        assert_eq!(opts.user_name.as_deref(), Some(NAME));

        let opts = ConnectOptionsBuilder::new()
            .user_name(NAME)
            .clear_user_name()
            .finalize();
        assert!(opts.user_name.is_none());

        // password: set then clear
        let opts = ConnectOptionsBuilder::new().password(PSWD).finalize();
        assert_eq!(opts.password.as_deref(), Some(PSWD.as_bytes()));

        let opts = ConnectOptionsBuilder::new()
            .password(PSWD)
            .clear_password()
            .finalize();
        assert!(opts.password.is_none());

        // will_message: set then clear with None
        let opts = ConnectOptionsBuilder::new()
            .will_message(msg.clone())
            .finalize();
        assert!(opts.will.is_some());

        let opts = ConnectOptionsBuilder::new()
            .will_message(msg)
            .will_message(None)
            .finalize();
        assert!(opts.will.is_none());

        // tls_options: set then clear with None
        let opts = ConnectOptionsBuilder::new().tls_options(ssl).finalize();
        assert!(opts.tls.is_some());

        let opts = ConnectOptionsBuilder::new()
            .tls_options(TlsOptions::default())
            .tls_options(None)
            .finalize();
        assert!(opts.tls.is_none());
    }

    /// Everything that is configuration survives a round trip. The
    /// authentication handler does not, being code.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_round_trip() {
        let msg = Message::new("lwt", "gone", QoS1);
        let opts = ConnectOptionsBuilder::new()
            .keep_alive_interval(Duration::from_secs(45))
            .clean_start(false)
            .max_inflight(7)
            .will_message(msg)
            .tls_options(TlsOptions::default())
            .user_name_password(NAME, PSWD)
            .connect_timeout(Duration::from_secs(9))
            .server_uris(&["mqtt://a:1883", "mqtt://b:1883"])
            .automatic_reconnect(Duration::from_secs(2), Duration::from_secs(30))
            .http_proxy("http://proxy:8080")
            .auth_handler(|_| Ok(Vec::new()))
            .finalize();
        assert!(opts.auth_handler.is_some());

        let back: ConnectOptions =
            serde_json::from_str(&serde_json::to_string(&opts).unwrap()).unwrap();
        assert_eq!(back.keep_alive_interval, Duration::from_secs(45));
        assert!(!back.clean_start);
        assert_eq!(back.max_inflight, 7);
        assert_eq!(back.will.as_ref().map(|w| w.topic()), Some("lwt"));
        assert!(back.tls.is_some());
        assert_eq!(back.user_name.as_deref(), Some(NAME));
        assert_eq!(back.password.as_deref(), Some(PSWD.as_bytes()));
        assert_eq!(back.timeout, Duration::from_secs(9));
        assert_eq!(back.server_uris.len(), 2);
        assert!(back.auto_reconnect);
        assert_eq!(back.min_retry_interval, Duration::from_secs(2));
        assert_eq!(back.http_proxy.as_deref(), Some("http://proxy:8080"));
        assert_eq!(back.mqtt_version, opts.mqtt_version);
        assert!(back.auth_handler.is_none(), "a handler cannot be read back");
    }

    /// Since the handler is dropped, options that name an authentication
    /// method no longer pass `check` after a round trip. That is the same
    /// mistake as configuring a method with no handler, reported the same way.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_drops_the_auth_pair() {
        let mut props = Properties::new();
        props.push(Property::AuthenticationMethod("SCRAM-SHA-1".into()));
        let opts = ConnectOptionsBuilder::new()
            .properties(props)
            .auth_handler(|_| Ok(Vec::new()))
            .finalize();
        opts.check().expect("a method with a handler is valid");

        let back: ConnectOptions =
            serde_json::from_str(&serde_json::to_string(&opts).unwrap()).unwrap();
        assert!(back.check().is_err(), "the method now has no handler");
    }

    /// An empty object is the default options, so a configuration file need
    /// only name what it changes.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_partial_input_uses_defaults() {
        let opts: ConnectOptions = serde_json::from_str(r#"{"max_inflight":3}"#).unwrap();
        let dflt = ConnectOptions::default();
        assert_eq!(opts.max_inflight, 3);
        assert_eq!(opts.keep_alive_interval, dflt.keep_alive_interval);
        assert_eq!(opts.mqtt_version, dflt.mqtt_version);
        assert_eq!(opts.clean_start, dflt.clean_start);
    }

    /// A property the specification does not allow is a configuration
    /// mistake, so `check` reports it rather than letting the connect token
    /// fail when the CONNECT is encoded.
    #[test]
    fn test_check_rejects_invalid_properties() {
        let mut props = Properties::new();
        // `push` takes it and marks the list; `try_push` would have refused.
        props.push(Property::ReceiveMaximum(0));
        assert!(!props.is_valid());

        let opts = ConnectOptionsBuilder::new_v5().properties(props).finalize();
        assert!(matches!(opts.check(), Err(Error::InvalidArgument(_))));

        // A sound set still passes.
        let mut good = Properties::new();
        good.try_push(Property::ReceiveMaximum(20)).unwrap();
        let opts = ConnectOptionsBuilder::new_v5().properties(good).finalize();
        assert!(opts.check().is_ok());
    }

    /// A connect property a CONNECT can't carry is refused, as it is in the
    /// disconnect properties.
    #[test]
    fn test_check_rejects_properties_out_of_context() {
        let props = Properties::from(vec![Property::ContentType("text/plain".into())]);
        let opts = ConnectOptionsBuilder::new_v5().properties(props).finalize();
        assert!(
            matches!(opts.check(), Err(Error::InvalidArgument(m)) if m.contains("CONNECT cannot carry"))
        );
    }

    /// The Will is checked as the CONNECT encoder would check it: its topic
    /// is a topic name, and its properties are valid ones a Will may carry.
    #[test]
    fn test_check_will() {
        let check = |will: Message| {
            ConnectOptionsBuilder::new_v5()
                .will_message(will)
                .finalize()
                .check()
        };
        let will = |topic: &str, props: Vec<Property>| {
            crate::MessageBuilder::new()
                .topic(topic)
                .payload("gone")
                .properties(props)
                .finalize()
        };
        let invalid = |res: Result<()>, what: &str| matches!(res, Err(Error::InvalidArgument(ref m)) if m.contains(what));

        for topic in ["", "a/#", "a/+/b", "a\0b"] {
            assert!(
                invalid(check(will(topic, vec![])), "Will topic"),
                "{topic:?}"
            );
        }
        for prop in [Property::TopicAlias(1), Property::SubscriptionIdentifier(1)] {
            assert!(
                invalid(check(will("a", vec![prop.clone()])), "a Will cannot carry"),
                "{prop:?}"
            );
        }
        let mut props = Properties::new();
        props.push(Property::MessageExpiryInterval(0));
        props.push(Property::PayloadFormatIndicator(7));
        let mut bad = will("a", vec![]);
        bad.props = props;
        assert!(invalid(check(bad), "a value"));

        let good = vec![
            Property::WillDelayInterval(10),
            Property::MessageExpiryInterval(60),
            Property::ContentType("text/plain".into()),
            Property::UserProperty("k".into(), "v".into()),
        ];
        assert!(check(will("status/me", good)).is_ok());
        // A v3 Will with a good topic and no properties passes.
        let opts = ConnectOptionsBuilder::new_v3()
            .will_message(will("status/me", vec![]))
            .finalize();
        assert!(opts.check().is_ok());
    }

    /// A session expiry rounds a fraction of a second up, and saturates at
    /// `u32::MAX`, never expiring, as the codec's Duration setter does.
    #[test]
    fn test_session_expiry_secs() {
        assert_eq!(session_expiry_secs(Duration::ZERO), 0);
        assert_eq!(session_expiry_secs(Duration::from_nanos(1)), 1);
        assert_eq!(session_expiry_secs(Duration::from_millis(1500)), 2);
        assert_eq!(session_expiry_secs(Duration::from_secs(90)), 90);
        let max = Duration::from_secs(u64::from(u32::MAX));
        assert_eq!(session_expiry_secs(max), u32::MAX);
        assert_eq!(session_expiry_secs(max + Duration::from_nanos(1)), u32::MAX);
        assert_eq!(session_expiry_secs(Duration::MAX), u32::MAX);

        let mut codec = Properties::new();
        for d in [Duration::from_millis(1500), Duration::MAX] {
            codec.clear();
            codec.try_push_session_expiry(d).unwrap();
            assert_eq!(
                codec.get_session_expiry_interval(),
                Some(session_expiry_secs(d))
            );
        }
    }

    /// A property setter replaces the value in place: the property keeps its
    /// position, and the list has one of it.
    #[test]
    fn test_property_setters_replace_in_place() {
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.session_expiry_interval(10)
            .receive_maximum(5)
            .session_expiry(Duration::from_secs(60));
        let opts = bld.finalize();
        let ids: Vec<_> = opts.props.iter().map(Property::property_id).collect();
        assert_eq!(
            ids,
            [
                PropertyId::SessionExpiryInterval,
                PropertyId::ReceiveMaximum
            ]
        );
        assert_eq!(opts.props.get_session_expiry_interval(), Some(60));
        assert!(opts.props.is_valid());
    }

    // The keep-alive goes on the wire as whole seconds, so the conversion
    // has to round. The case that matters is a non-zero interval under a
    // second: truncating it to zero would *disable* keep-alive, which is
    // the opposite of asking for a fast one.
    #[test]
    fn test_keep_alive_secs_rounding() {
        let secs = |d| {
            ConnectOptionsBuilder::new()
                .keep_alive_interval(d)
                .finalize()
                .keep_alive_secs()
        };

        // Zero stays zero: that is how keep-alive is switched off.
        assert_eq!(0, secs(Duration::ZERO));

        // Anything non-zero below a second rounds up to one.
        assert_eq!(1, secs(Duration::from_nanos(1)));
        assert_eq!(1, secs(Duration::from_millis(1)));
        assert_eq!(1, secs(Duration::from_millis(500)));
        assert_eq!(1, secs(Duration::from_millis(999)));

        // At or above a second, the fractional part is dropped.
        assert_eq!(1, secs(Duration::from_secs(1)));
        assert_eq!(1, secs(Duration::from_millis(1900)));
        assert_eq!(45, secs(Duration::from_millis(45_999)));
        assert_eq!(60, secs(Duration::from_secs(60)));

        // The field is a u16, so a longer interval saturates.
        assert_eq!(u16::MAX, secs(Duration::from_secs(u16::MAX as u64)));
        assert_eq!(u16::MAX, secs(Duration::from_secs(1_000_000)));

        // And the default.
        assert_eq!(60, ConnectOptions::new().keep_alive_secs());
    }

    // A connect timeout is the client's own timer, so it is used as given,
    // and zero means no deadline at all.
    #[test]
    fn test_connect_timeout_passed_through() {
        let opts = ConnectOptionsBuilder::new()
            .connect_timeout(Duration::from_millis(250))
            .finalize();
        assert_eq!(Duration::from_millis(250), opts.timeout);

        let opts = ConnectOptionsBuilder::new()
            .connect_timeout(Duration::ZERO)
            .finalize();
        assert!(opts.timeout.is_zero());

        assert_eq!(Duration::from_secs(30), ConnectOptions::new().timeout);
    }

    // An upper retry bound below the lower one would make the delay shrink
    // on the first failure, so it is refused rather than reordered.
    #[test]
    fn test_retry_interval_order_is_checked() {
        let opts = ConnectOptionsBuilder::new()
            .automatic_reconnect(Duration::from_secs(10), Duration::from_secs(2))
            .finalize();
        assert!(
            matches!(opts.check(), Err(Error::InvalidArgument(msg)) if msg.contains("max_retry_interval"))
        );

        // Equal is fine: a fixed retry interval with no backoff.
        let opts = ConnectOptionsBuilder::new()
            .automatic_reconnect(Duration::from_secs(5), Duration::from_secs(5))
            .finalize();
        assert!(opts.check().is_ok());

        // A zero minimum is allowed; the backoff handles it.
        let opts = ConnectOptionsBuilder::new()
            .automatic_reconnect(Duration::ZERO, Duration::from_secs(60))
            .finalize();
        assert!(opts.check().is_ok());

        // Without auto-reconnect the intervals are unused, so the order of
        // two values nothing reads is not worth failing a connect over.
        let mut opts = ConnectOptions::new();
        opts.min_retry_interval = Duration::from_secs(10);
        opts.max_retry_interval = Duration::from_secs(2);
        assert!(!opts.auto_reconnect);
        assert!(opts.check().is_ok());
    }

    #[test]
    fn test_session_expiry() {
        let secs = |opts: &ConnectOptions| opts.props.get_session_expiry_interval();

        let opts = ConnectOptionsBuilder::new_v5()
            .session_expiry(Duration::from_secs(3600))
            .finalize();
        assert_eq!(secs(&opts), Some(3600));

        // A fractional second rounds up; never down to zero.
        let opts = ConnectOptionsBuilder::new_v5()
            .session_expiry(Duration::from_millis(1500))
            .finalize();
        assert_eq!(secs(&opts), Some(2));
        let opts = ConnectOptionsBuilder::new_v5()
            .session_expiry(Duration::from_nanos(1))
            .finalize();
        assert_eq!(secs(&opts), Some(1));

        // Past the property's range, it saturates at "never expires".
        let opts = ConnectOptionsBuilder::new_v5()
            .session_expiry(Duration::MAX)
            .finalize();
        assert_eq!(secs(&opts), Some(u32::MAX));

        // The last call wins, leaving one valid property; other connect
        // properties set before it are kept.
        let opts = ConnectOptionsBuilder::new_v5()
            .properties(Properties::builder().receive_maximum(10))
            .session_expiry(Duration::from_secs(60))
            .session_expiry(Duration::ZERO)
            .finalize();
        assert_eq!(secs(&opts), Some(0));
        assert_eq!(opts.props.get_receive_maximum(), Some(10));
        assert_eq!(opts.props.len(), 2);
        assert!(opts.props.is_valid());
        assert!(opts.check().is_ok());

        // Like any connect property, it needs v5.
        let opts = ConnectOptionsBuilder::new_v3()
            .session_expiry(Duration::from_secs(60))
            .finalize();
        assert!(matches!(opts.check(), Err(Error::WrongMqttVersion)));
    }

    #[test]
    fn test_session_expiry_in_larger_units() {
        let secs = |b: &mut ConnectOptionsBuilder| b.finalize().props.get_session_expiry_interval();

        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_minutes(5)),
            Some(300)
        );
        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_hours(1)),
            Some(3600)
        );
        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_days(1)),
            Some(86_400)
        );
        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_days(0)),
            Some(0)
        );

        // Past the property's range, and past u64 seconds, it is "never".
        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_days(50_000)),
            Some(u32::MAX)
        );
        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_minutes(u32::MAX)),
            Some(u32::MAX)
        );

        assert_eq!(
            secs(ConnectOptionsBuilder::new_v5().session_expiry_interval(90)),
            Some(90)
        );

        // They replace one another, and session_expiry, whichever is used.
        let opts = ConnectOptionsBuilder::new_v5()
            .session_expiry_days(1)
            .session_expiry_hours(2)
            .finalize();
        assert_eq!(opts.props.get_session_expiry_interval(), Some(7200));
        assert_eq!(opts.props.len(), 1);

        let opts = ConnectOptionsBuilder::new_v5()
            .session_expiry(Duration::from_secs(5))
            .session_expiry_interval(10)
            .finalize();
        assert_eq!(opts.props.get_session_expiry_interval(), Some(10));
        assert_eq!(opts.props.len(), 1);
        assert!(opts.props.is_valid());
    }

    #[test]
    fn test_will_message_from_builder() {
        let opts = ConnectOptionsBuilder::new_v5()
            .will_message(
                crate::MessageBuilder::new()
                    .topic("status/me")
                    .payload("offline")
                    .qos(QoS::AtLeastOnce),
            )
            .finalize();
        let will = opts.will.as_ref().expect("a Will");
        assert_eq!(will.topic(), "status/me");
        assert_eq!(will.payload(), b"offline");

        // None still clears it.
        let opts = ConnectOptionsBuilder::new_v5()
            .will_message(crate::MessageBuilder::new().topic("x"))
            .will_message(None)
            .finalize();
        assert!(opts.will.is_none());
    }

    #[test]
    fn test_will_delay() {
        let will = || {
            crate::MessageBuilder::new()
                .topic("status/me")
                .payload("gone")
        };
        let delay = |opts: &ConnectOptions| opts.will.as_ref()?.props.get_will_delay_interval();

        // Before or after the Will, the delay ends up in it.
        let opts = ConnectOptionsBuilder::new_v5()
            .will_delay_interval(30)
            .will_message(will())
            .finalize();
        assert_eq!(delay(&opts), Some(30));
        assert!(opts.props.is_empty());
        assert!(opts.check().is_ok());

        let opts = ConnectOptionsBuilder::new_v5()
            .will_message(will())
            .will_delay(Duration::from_millis(1500))
            .finalize();
        assert_eq!(delay(&opts), Some(2));

        // It replaces one already in the Will, and the last setting wins.
        let opts: ConnectOptions = ConnectOptionsBuilder::new_v5()
            .will_message(will().properties([Property::WillDelayInterval(5)]))
            .will_delay_interval(10)
            .will_delay(Duration::MAX)
            .into();
        let w = opts.will.as_ref().unwrap();
        assert_eq!(w.props.get_all(PropertyId::WillDelayInterval).count(), 1);
        assert_eq!(delay(&opts), Some(u32::MAX));

        // By value too.
        let mut b = ConnectOptionsBuilder::new_v5();
        b.will_message(will()).will_delay_interval(7);
        assert_eq!(delay(&ConnectOptions::from(b)), Some(7));

        // With no Will the mistake is reported, not lost.
        let opts = ConnectOptionsBuilder::new_v5()
            .will_delay_interval(30)
            .finalize();
        assert!(opts.will.is_none());
        assert!(matches!(opts.check(), Err(Error::InvalidArgument(_))));

        // A Will with properties needs v5.
        let opts = ConnectOptionsBuilder::new_v3()
            .will_message(will())
            .will_delay_interval(30)
            .finalize();
        assert!(matches!(opts.check(), Err(Error::WrongMqttVersion)));
    }

    /// The builder's `Debug` is the options', with the password redacted,
    /// and then the Will delay it holds.
    #[test]
    fn test_builder_debug_redacts_password() {
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.user_name("me")
            .password("s3cret")
            .will_delay_interval(30);
        let dbg = format!("{bld:?}");
        assert!(
            dbg.starts_with("ConnectOptionsBuilder(ConnectOptions {"),
            "{dbg}"
        );
        assert!(dbg.contains("\"me\""), "{dbg}");
        assert!(!dbg.contains("s3cret"), "{dbg}");
        assert!(dbg.ends_with("Some(30))"), "{dbg}");
    }

    /// `insert_user` replaces the value of a user property with the key, in
    /// place, and adds one with a new key; `user_property` always adds.
    #[test]
    fn test_insert_user() {
        let opts = ConnectOptionsBuilder::new_v5()
            .user_property("a", "1")
            .user_property("b", "2")
            .insert_user("a", "3")
            .insert_user("c", "4")
            .user_property("c", "5")
            .finalize();
        let users: Vec<_> = opts.props.user_iter().collect();
        assert_eq!(users, [("a", "3"), ("b", "2"), ("c", "4"), ("c", "5")]);
    }

    /// `insert_properties` merges: what a named setter set survives, a
    /// property allowed once replaces the one there in its place, and a user
    /// property is added. `properties` still replaces the lot.
    #[test]
    fn test_insert_properties_merges() {
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.session_expiry_interval(10)
            .receive_maximum(5)
            .user_property("a", "1")
            .insert_properties(vec![
                Property::ReceiveMaximum(20),
                Property::UserProperty("b".into(), "2".into()),
                Property::TopicAliasMaximum(8),
            ]);
        let opts = bld.finalize();
        let ids: Vec<_> = opts.props.iter().map(Property::property_id).collect();
        assert_eq!(
            ids,
            [
                PropertyId::SessionExpiryInterval,
                PropertyId::ReceiveMaximum,
                PropertyId::UserProperty,
                PropertyId::UserProperty,
                PropertyId::TopicAliasMaximum,
            ]
        );
        assert_eq!(opts.props.get_session_expiry_interval(), Some(10));
        assert_eq!(opts.props.get_receive_maximum(), Some(20));
        let users: Vec<_> = opts.props.user_iter().collect();
        assert_eq!(users, [("a", "1"), ("b", "2")]);
        assert!(opts.props.is_valid());

        let opts = bld.properties(vec![Property::ReceiveMaximum(1)]).finalize();
        assert_eq!(opts.props.len(), 1);
    }

    #[test]
    fn test_from_builder() {
        fn take<T: Into<Option<ConnectOptions>>>(opts: T) -> Option<ConnectOptions> {
            opts.into()
        }

        // By value, moving the options out.
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.session_expiry_hours(1);
        let opts: ConnectOptions = bld.into();
        assert_eq!(opts.props.get_session_expiry_interval(), Some(3600));

        // From a chain of setters, as is and as an optional value.
        let opts: ConnectOptions = ConnectOptionsBuilder::new_v5().clean_start(false).into();
        assert!(!opts.clean_start());
        let opts = take(
            ConnectOptionsBuilder::new_v5()
                .keep_alive_interval(Duration::from_secs(5))
                .session_expiry_minutes(2),
        )
        .expect("Some");
        assert_eq!(opts.keep_alive_interval, Duration::from_secs(5));
        assert_eq!(opts.props.get_session_expiry_interval(), Some(120));

        // A builder by value, as `connect()` takes it: one with no setters
        // called, and one held in a variable, which moves.
        let opts = take(ConnectOptionsBuilder::new_v5()).expect("Some");
        assert_eq!(opts.mqtt_version, Some(MqttVersion::V5));
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.clean_start(false);
        assert!(!take(bld).expect("Some").clean_start());

        // That builds the options as `finalize()` does, so a Will Delay
        // Interval held by the builder goes into the Will.
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.will_delay_interval(30)
            .will_message(Message::new("status/me", "gone", QoS::QoS1));
        let opts = take(bld).expect("Some");
        let will = opts.will.as_ref().expect("a Will");
        assert_eq!(will.props.get_u32(PropertyId::WillDelayInterval), Some(30));
        assert!(!opts.props.contains(PropertyId::WillDelayInterval));

        // The forms that worked before still do.
        assert!(take(None).is_none());
        assert!(take(ConnectOptions::new_v5()).is_some());
    }

    #[test]
    fn test_connect_property_setters() {
        let opts = ConnectOptionsBuilder::new_v5()
            .receive_maximum(20)
            .maximum_packet_size(1 << 20)
            .topic_alias_maximum(10)
            .request_problem_info(false)
            .request_response_info(true)
            .user_property("app", "test")
            .user_property("app", "again")
            .finalize();

        let p = &opts.props;
        assert_eq!(p.get_receive_maximum(), Some(20));
        assert_eq!(p.get_maximum_packet_size(), Some(1 << 20));
        assert_eq!(p.get_topic_alias_maximum(), Some(10));
        assert_eq!(p.get_request_problem_information(), Some(false));
        assert_eq!(p.get_request_response_information(), Some(true));
        let users: Vec<_> = p.user_iter().collect();
        assert_eq!(users, [("app", "test"), ("app", "again")]);
        assert!(p.is_valid());
        assert!(opts.check().is_ok());

        // The single-valued ones replace what was set before.
        let opts = ConnectOptionsBuilder::new_v5()
            .receive_maximum(1)
            .receive_maximum(2)
            .maximum_packet_size(100)
            .maximum_packet_size(200)
            .topic_alias_maximum(1)
            .topic_alias_maximum(2)
            .request_problem_info(true)
            .request_problem_info(false)
            .request_response_info(false)
            .request_response_info(true)
            .finalize();
        assert_eq!(opts.props.len(), 5);
        assert_eq!(opts.props.get_receive_maximum(), Some(2));
        assert_eq!(opts.props.get_maximum_packet_size(), Some(200));
        assert_eq!(opts.props.get_topic_alias_maximum(), Some(2));
        assert!(opts.check().is_ok());

        // Zero is not a valid Receive Maximum or Maximum Packet Size.
        for opts in [
            ConnectOptionsBuilder::new_v5()
                .receive_maximum(0)
                .finalize(),
            ConnectOptionsBuilder::new_v5()
                .maximum_packet_size(0)
                .finalize(),
        ] {
            assert!(matches!(opts.check(), Err(Error::InvalidArgument(_))));
        }

        // Like any connect property, they need v5.
        let opts = ConnectOptionsBuilder::new_v3()
            .receive_maximum(10)
            .finalize();
        assert!(matches!(opts.check(), Err(Error::WrongMqttVersion)));
    }

    /// `take` gives what `finalize` would, Will Delay Interval included,
    /// moving rather than copying, and resets the whole builder.
    #[test]
    fn test_take() {
        let mut bld = ConnectOptionsBuilder::new_v5();
        bld.user_name(NAME)
            .password(PSWD)
            .will_message(crate::Message::new("will", "bye", QoS1))
            .will_delay_interval(30);

        let name_ptr = bld.0.user_name.as_ref().unwrap().as_ptr();
        let expected = format!("{:?}", bld.finalize());

        let opts = bld.take();
        assert_eq!(format!("{opts:?}"), expected);
        assert_eq!(opts.user_name.as_ref().unwrap().as_ptr(), name_ptr);
        assert_eq!(opts.password.as_deref(), Some(PSWD.as_bytes()));
        let will = opts.will.as_ref().unwrap();
        assert_eq!(will.props.get_will_delay_interval(), Some(30));

        // Nothing is left behind: not the version, nor the Will delay.
        assert_eq!(bld.1, None);
        assert_eq!(
            format!("{:?}", bld.finalize()),
            format!("{:?}", ConnectOptions::default())
        );

        // The builder can be used again, and `take` ends a chain.
        let opts = bld.user_name("other").take();
        assert_eq!(opts.user_name.as_deref(), Some("other"));
        assert_eq!(opts.mqtt_version, None);
        assert!(opts.will.is_none());
    }
}
