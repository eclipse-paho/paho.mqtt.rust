// diconnect_options.rs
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

//! Disconnect options for the Paho MQTT Rust client library.
//!
//! This contains the structures to define the options for disconnecting from
//! the MQTT broker/server.

use crate::{Properties, Property, ReasonCode};
use std::time::Duration;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// The collection of options for disconnecting from the client.
#[derive(Debug, Default, Clone)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
pub struct DisconnectOptions {
    /// A delay to disconnect to allow any in-flight messages to complete.
    /// This has a resolution of milliseconds.
    pub timeout: Duration,
    /// MQTT v5 reason code for disconnect
    pub reason_code: ReasonCode,
    /// MQTT v5 disconnect properties
    pub props: Properties,
}

impl DisconnectOptions {
    /// Create disconnect options
    pub fn new() -> Self {
        Self::default()
    }

    /// Create disconnect options with the specified timeout.
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            timeout,
            ..Self::default()
        }
    }

    /// Gets the properties used to disconnect.
    pub fn properties(&self) -> &Properties {
        &self.props
    }

    /// Gets the reason code sent with the disconnect.
    ///
    /// The fields of this struct are public, so new code can simply read
    /// [`reason_code`](Self::reason_code). The accessor is kept for
    /// compatibility with the v1.x API.
    pub fn reason_code(&self) -> ReasonCode {
        self.reason_code
    }

    /// Checks the options for values that cannot work, so that they can be
    /// tested before disconnecting. `disconnect()` makes the same checks,
    /// failing with the same error, before anything is sent:
    ///
    /// - the reason code must be one a client may send in a DISCONNECT
    ///   (MQTT v5 §3.14.2.1), not one only a server sends;
    /// - each property must be one a DISCONNECT may carry (§3.14.2.2), with
    ///   a valid value.
    ///
    /// Both fail with [`Error::InvalidArgument`](crate::Error::InvalidArgument).
    ///
    /// `disconnect()` also checks what depends on the connection, which
    /// these options can't know: that a v3 connection is given neither a
    /// reason code other than `NormalDisconnection` nor properties
    /// ([`Error::WrongMqttVersion`](crate::Error::WrongMqttVersion)), and
    /// that a session expiry isn't raised from the 0 the CONNECT asked for
    /// (§3.14.2.2.2).
    pub fn check(&self) -> crate::Result<()> {
        use crate::Error;
        use paho_mqtt_codec::{PacketType, Sender};

        if !self
            .reason_code
            .is_allowed_from(PacketType::Disconnect, Sender::Client)
        {
            return Err(Error::InvalidArgument(format!(
                "a client cannot send {:?} in a DISCONNECT (MQTT v5 3.14.2.1)",
                self.reason_code
            )));
        }
        if !self.props.is_valid() {
            return Err(Error::InvalidArgument(
                "the DISCONNECT properties hold a value the specification does not allow".into(),
            ));
        }
        if self.props.check_context(PacketType::Disconnect).is_err() {
            return Err(Error::InvalidArgument(
                "the DISCONNECT properties hold one a DISCONNECT cannot carry".into(),
            ));
        }
        Ok(())
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Builder
/////////////////////////////////////////////////////////////////////////////

/// Builder to create the options for disconnecting from an MQTT server.
#[derive(Debug, Default, Clone)]
pub struct DisconnectOptionsBuilder(DisconnectOptions);

impl DisconnectOptionsBuilder {
    /// Create a new `DisconnectOptionsBuilder`
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the time interval to allow the disconnect to complete.
    /// This specifies the time to allow in-flight messages to complete.
    ///
    /// # Arguments
    ///
    /// * `timeout` The time interval to allow the disconnect to
    ///   complete. This has a resolution of milliseconds.
    pub fn timeout(&mut self, timeout: Duration) -> &mut Self {
        self.0.timeout = timeout;
        self
    }

    /// Set the reason for the disconnect.
    ///
    /// The valid disconnect reasons are listed here in the spec:
    /// <https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901208>
    pub fn reason_code(&mut self, reason_code: ReasonCode) -> &mut Self {
        self.0.reason_code = reason_code;
        self
    }

    /// Tell the server to publish the will message on this disconnect.
    ///
    /// This sets the reason code in the options to 0x04:
    ///   "Disconnect with Will Message"
    pub fn publish_will_message(&mut self) -> &mut Self {
        self.0.reason_code = ReasonCode::DisconnectWithWillMessage;
        self
    }

    /// Sets the collection of properties for the disconnect.
    ///
    /// This replaces the whole collection, including any property a named
    /// setter has set. To merge properties into those already set instead,
    /// use [`insert_properties`](Self::insert_properties).
    ///
    /// # Arguments
    ///
    /// `props` The collection of properties to include with the disconnect
    /// message: anything that converts into [`Properties`] — a collection,
    /// `None` or `Some`, a [`PropertiesBuilder`](crate::PropertiesBuilder)
    /// without `finalize()`, or a `Vec`, array or slice of [`Property`].
    /// `None` clears them.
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
    /// disconnect property, these are MQTT v5 only.
    pub fn insert_properties<P>(&mut self, props: P) -> &mut Self
    where
        P: Into<Properties>,
    {
        for prop in props.into() {
            self.0.props.insert(prop);
        }
        self
    }

    /// Sets a human-readable reason for the disconnect as v5 Reason String.
    ///
    /// This is used for logging and diagnostics. The server is not expected
    /// to parse it.
    ///
    /// This replaces a Reason String already set, should be called after
    /// [`properties`](Self::properties), which replaces the whole
    /// collection, and is MQTT v5 only: on a v3 connection the disconnect
    /// fails with [`Error::WrongMqttVersion`](crate::Error::WrongMqttVersion).
    pub fn reason_string<S: Into<String>>(&mut self, reason: S) -> &mut Self {
        self.0.props.insert(Property::ReasonString(reason.into()));
        self
    }

    /// Adds a user property to the DISCONNECT, a name-value pair the
    /// application defines.
    ///
    /// Unlike the other disconnect property setters this adds rather than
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

    /// Sets a user property to the DISCONNECT, replacing the value of one with the same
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

    /// Changes how long the server keeps the session after this disconnect:
    /// the v5 Session Expiry Interval, overriding the one sent in the
    /// CONNECT.
    ///
    /// The property carries whole seconds, so a fractional second is rounded
    /// up, and a duration of more than `u32::MAX` seconds, up to and
    /// including [`Duration::MAX`], is sent as `u32::MAX`, a session that
    /// never expires. `Duration::ZERO` ends the session now.
    ///
    /// A non-zero value is only allowed when the CONNECT asked for a
    /// non-zero one: a session that was to end with the connection cannot
    /// be extended here (§3.14.2.2.2). The disconnect is refused with
    /// [`Error::InvalidArgument`](crate::Error::InvalidArgument) otherwise,
    /// rather than sent for the server to reject. Like
    /// [`reason_string`](Self::reason_string), this replaces a value already
    /// set, should be called after [`properties`](Self::properties), and is
    /// MQTT v5 only.
    pub fn session_expiry(&mut self, expiry: Duration) -> &mut Self {
        self.session_expiry_interval(crate::connect_options::session_expiry_secs(expiry))
    }

    /// Changes how long the server keeps the session after this disconnect,
    /// in seconds: the v5 Session Expiry Interval.
    ///
    /// The same as [`session_expiry`](Self::session_expiry), including what
    /// it may not do; zero ends the session now and `u32::MAX` never expires.
    pub fn session_expiry_interval(&mut self, secs: u32) -> &mut Self {
        self.0.props.insert(Property::SessionExpiryInterval(secs));
        self
    }

    /// Changes the session expiry to a number of minutes.
    ///
    /// The same as [`session_expiry_interval`](Self::session_expiry_interval)
    /// with `minutes * 60` seconds, saturating at `u32::MAX`, a session that
    /// never expires.
    pub fn session_expiry_minutes(&mut self, minutes: u32) -> &mut Self {
        self.session_expiry_interval(minutes.saturating_mul(60))
    }

    /// Changes the session expiry to a number of hours.
    ///
    /// The same as [`session_expiry_interval`](Self::session_expiry_interval)
    /// with `hours * 3600` seconds, saturating at `u32::MAX`, a session that
    /// never expires.
    pub fn session_expiry_hours(&mut self, hours: u32) -> &mut Self {
        self.session_expiry_interval(hours.saturating_mul(3600))
    }

    /// Changes the session expiry to a number of days.
    ///
    /// The same as [`session_expiry_interval`](Self::session_expiry_interval)
    /// with `days * 86_400` seconds, saturating at `u32::MAX`, a session that
    /// never expires.
    pub fn session_expiry_days(&mut self, days: u32) -> &mut Self {
        self.session_expiry_interval(days.saturating_mul(86_400))
    }

    /// Takes the disconnect options out of the builder, leaving it in its
    /// default state.
    ///
    /// The options are those [`finalize`](Self::finalize) would return, but
    /// moved rather than copied. The builder can be used again, starting
    /// from the defaults.
    pub fn take(&mut self) -> DisconnectOptions {
        std::mem::take(self).into()
    }

    /// Finalize the builder to create the disconnect options.
    pub fn finalize(&self) -> DisconnectOptions {
        self.0.clone()
    }
}

/// Takes the options a builder holds, the same as
/// [`DisconnectOptionsBuilder::finalize`] but without the copy.
impl From<DisconnectOptionsBuilder> for DisconnectOptions {
    fn from(builder: DisconnectOptionsBuilder) -> Self {
        builder.0
    }
}

/// Copies out the options a builder holds, the same as
/// [`DisconnectOptionsBuilder::finalize`].
///
/// The builder's setters return `&mut DisconnectOptionsBuilder`, so this is
/// the conversion a chain of them reaches.
impl From<&mut DisconnectOptionsBuilder> for DisconnectOptions {
    fn from(builder: &mut DisconnectOptionsBuilder) -> Self {
        builder.finalize()
    }
}

/// Lets a chain of the builder's setters stand in for the optional options
/// that [`AsyncClient::disconnect`](crate::AsyncClient::disconnect) and
/// [`Client::disconnect`](crate::Client::disconnect) take, without
/// `finalize()`:
/// `cli.disconnect(DisconnectOptionsBuilder::new().reason_string("bye"))`.
///
/// `Into` does not chain, so the impl above does not reach
/// `Option<DisconnectOptions>` on its own.
impl From<&mut DisconnectOptionsBuilder> for Option<DisconnectOptions> {
    fn from(builder: &mut DisconnectOptionsBuilder) -> Self {
        Some(builder.finalize())
    }
}

/// Lets a builder be given by value for the optional options that
/// [`AsyncClient::disconnect`](crate::AsyncClient::disconnect) and
/// [`Client::disconnect`](crate::Client::disconnect) take: one held in a
/// variable, `cli.disconnect(builder)`, which moves rather than copies, or
/// one with no setters called,
/// `cli.disconnect(DisconnectOptionsBuilder::new())`.
impl From<DisconnectOptionsBuilder> for Option<DisconnectOptions> {
    fn from(builder: DisconnectOptionsBuilder) -> Self {
        Some(builder.0)
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Error, Properties, Property, ReasonCode};

    /// A reason code only a server sends, or a property a DISCONNECT can't
    /// carry, is refused; the defaults and a client's own are taken.
    #[test]
    fn test_check() {
        assert!(DisconnectOptions::new().check().is_ok());
        let opts = DisconnectOptionsBuilder::new()
            .publish_will_message()
            .reason_string("bye")
            .user_property("k", "v")
            .session_expiry_interval(0)
            .finalize();
        assert!(opts.check().is_ok());

        let opts = DisconnectOptionsBuilder::new()
            .reason_code(ReasonCode::ServerShuttingDown)
            .finalize();
        assert!(
            matches!(opts.check(), Err(Error::InvalidArgument(m)) if m.contains("ServerShuttingDown"))
        );

        let opts = DisconnectOptionsBuilder::new()
            .properties(vec![Property::TopicAlias(1)])
            .finalize();
        assert!(matches!(opts.check(), Err(Error::InvalidArgument(_))));
    }

    #[test]
    fn test_reason_code() {
        let opts = DisconnectOptionsBuilder::new().finalize();
        assert_eq!(opts.reason_code, ReasonCode::NormalDisconnection);

        let opts = DisconnectOptionsBuilder::new()
            .reason_code(ReasonCode::DisconnectWithWillMessage)
            .finalize();
        assert_eq!(opts.reason_code, ReasonCode::DisconnectWithWillMessage);

        let opts = DisconnectOptionsBuilder::new()
            .publish_will_message()
            .finalize();
        assert_eq!(opts.reason_code, ReasonCode::DisconnectWithWillMessage);
    }

    #[test]
    fn test_properties() {
        use crate::{Property, PropertyId};

        let opts = DisconnectOptions::new();
        assert!(opts.properties().is_empty());

        let opts = DisconnectOptionsBuilder::new().finalize();
        assert!(opts.properties().is_empty());

        let mut props = Properties::new();
        props.push(Property::SessionExpiryInterval(1000));
        props.push(Property::ReasonString("causeIwanna".into()));

        let opts = DisconnectOptionsBuilder::new().properties(props).finalize();
        let props = opts.properties();

        assert!(!props.is_empty());

        assert_eq!(
            props.get(PropertyId::SessionExpiryInterval),
            Some(&Property::SessionExpiryInterval(1000))
        );
        assert_eq!(
            props.get(PropertyId::ReasonString),
            Some(&Property::ReasonString("causeIwanna".into()))
        );

        assert_eq!(props.get(PropertyId::ContentType), None);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_round_trip() {
        let opts = DisconnectOptionsBuilder::new()
            .timeout(Duration::from_millis(1500))
            .reason_code(ReasonCode::DisconnectWithWillMessage)
            .finalize();
        let back: DisconnectOptions =
            serde_json::from_str(&serde_json::to_string(&opts).unwrap()).unwrap();
        assert_eq!(back.timeout, Duration::from_millis(1500));
        assert_eq!(back.reason_code, ReasonCode::DisconnectWithWillMessage);

        // Missing fields come from the default.
        let empty: DisconnectOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(empty.reason_code, DisconnectOptions::default().reason_code);
    }

    // The accessor removed when the field became public.
    #[test]
    fn test_reason_code_accessor() {
        let opts = DisconnectOptionsBuilder::new()
            .reason_code(ReasonCode::DisconnectWithWillMessage)
            .finalize();
        assert_eq!(ReasonCode::DisconnectWithWillMessage, opts.reason_code());
        assert_eq!(
            ReasonCode::NormalDisconnection,
            DisconnectOptions::new().reason_code()
        );
    }

    #[test]
    fn test_reason_string() {
        let opts = DisconnectOptionsBuilder::new()
            .reason_string("going away")
            .reason_string("shutting down")
            .finalize();
        assert_eq!(
            opts.props.get_reason_string().as_deref(),
            Some("shutting down")
        );
        assert_eq!(opts.props.len(), 1);
        assert!(opts.props.is_valid());
    }

    #[test]
    fn test_session_expiry() {
        let secs =
            |b: &mut DisconnectOptionsBuilder| b.finalize().props.get_session_expiry_interval();

        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry(Duration::from_millis(1500))),
            Some(2)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry(Duration::ZERO)),
            Some(0)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry(Duration::MAX)),
            Some(u32::MAX)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry_interval(90)),
            Some(90)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry_minutes(5)),
            Some(300)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry_hours(1)),
            Some(3600)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry_days(1)),
            Some(86_400)
        );
        assert_eq!(
            secs(DisconnectOptionsBuilder::new().session_expiry_days(50_000)),
            Some(u32::MAX)
        );

        // They replace one another, and keep the other properties.
        let opts = DisconnectOptionsBuilder::new()
            .reason_string("bye")
            .session_expiry_days(1)
            .session_expiry(Duration::from_secs(30))
            .session_expiry_minutes(2)
            .finalize();
        assert_eq!(opts.props.get_session_expiry_interval(), Some(120));
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));
        assert_eq!(opts.props.len(), 2);
        assert!(opts.props.is_valid());
    }

    /// `insert_user` replaces the value of a user property with the key, in
    /// place, and adds one with a new key.
    #[test]
    fn test_insert_user() {
        let opts = DisconnectOptionsBuilder::new()
            .user_property("a", "1")
            .reason_string("bye")
            .insert_user("a", "2")
            .insert_user("b", "3")
            .finalize();
        let users: Vec<_> = opts.props.user_iter().collect();
        assert_eq!(users, [("a", "2"), ("b", "3")]);
        assert_eq!(opts.props.len(), 3);
    }

    /// `insert_properties` merges into what the named setters set, rather
    /// than replacing it.
    #[test]
    fn test_insert_properties_merges() {
        use crate::PropertyId;
        let mut bld = DisconnectOptionsBuilder::new();
        bld.reason_string("bye")
            .session_expiry_interval(60)
            .insert_properties(vec![
                Property::SessionExpiryInterval(0),
                Property::UserProperty("k".into(), "v".into()),
            ]);
        let opts = bld.finalize();
        let ids: Vec<_> = opts.props.iter().map(Property::property_id).collect();
        assert_eq!(
            ids,
            [
                PropertyId::ReasonString,
                PropertyId::SessionExpiryInterval,
                PropertyId::UserProperty
            ]
        );
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));
        assert_eq!(opts.props.get_session_expiry_interval(), Some(0));
        assert!(opts.check().is_ok());
    }

    #[test]
    fn test_from_builder() {
        let mut bld = DisconnectOptionsBuilder::new();
        bld.timeout(Duration::from_secs(3))
            .reason_code(ReasonCode::DisconnectWithWillMessage)
            .reason_string("bye");
        let opts: DisconnectOptions = bld.into();
        assert_eq!(opts.timeout, Duration::from_secs(3));
        assert_eq!(opts.reason_code, ReasonCode::DisconnectWithWillMessage);
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));
    }

    #[test]
    fn test_from_builder_chain() {
        fn take<T: Into<Option<DisconnectOptions>>>(opts: T) -> Option<DisconnectOptions> {
            opts.into()
        }

        let opts: DisconnectOptions = DisconnectOptionsBuilder::new().reason_string("bye").into();
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));

        let opts = take(
            DisconnectOptionsBuilder::new()
                .reason_code(ReasonCode::DisconnectWithWillMessage)
                .session_expiry_minutes(1),
        )
        .expect("Some");
        assert_eq!(opts.reason_code, ReasonCode::DisconnectWithWillMessage);
        assert_eq!(opts.props.get_session_expiry_interval(), Some(60));

        // A builder by value, as `disconnect()` takes it: one with no
        // setters called, and one held in a variable, which moves.
        let opts = take(DisconnectOptionsBuilder::new()).expect("Some");
        assert_eq!(opts.reason_code, ReasonCode::NormalDisconnection);
        let mut bld = DisconnectOptionsBuilder::new();
        bld.publish_will_message().reason_string("bye");
        let opts = take(bld).expect("Some");
        assert_eq!(opts.reason_code, ReasonCode::DisconnectWithWillMessage);
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));

        // The forms that worked before still do.
        assert!(take(None).is_none());
        assert!(take(DisconnectOptions::new()).is_some());
    }

    #[test]
    fn test_user_property() {
        let opts = DisconnectOptionsBuilder::new()
            .reason_string("bye")
            .user_property("k", "1")
            .user_property("k", "2")
            .finalize();
        let users: Vec<_> = opts.props.user_iter().collect();
        assert_eq!(users, [("k", "1"), ("k", "2")]);
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));
    }

    /// `take` moves the options out and leaves the builder at its defaults.
    #[test]
    fn test_take() {
        let mut bld = DisconnectOptionsBuilder::new();
        bld.timeout(Duration::from_secs(5))
            .publish_will_message()
            .reason_string("bye");

        let opts = bld.take();
        assert_eq!(opts.timeout, Duration::from_secs(5));
        assert_eq!(opts.reason_code, ReasonCode::DisconnectWithWillMessage);
        assert_eq!(opts.props.get_reason_string().as_deref(), Some("bye"));

        let opts = bld.take();
        assert_eq!(opts.timeout, DisconnectOptions::default().timeout);
        assert_eq!(opts.reason_code, ReasonCode::NormalDisconnection);
        assert!(opts.props.is_empty());
    }
}
