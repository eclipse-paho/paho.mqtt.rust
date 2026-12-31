// message.rs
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

use crate::{
    QoS, Result,
    properties::{Properties, Property, PropertyId},
};
use bytes::{Bytes, BytesMut};
use paho_mqtt_codec::Publish as PublishPacket;
use std::{
    borrow::Cow,
    collections::VecDeque,
    ffi::{CStr, CString},
    fmt,
    time::Duration,
};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/////////////////////////////////////////////////////////////////////////////

/// An MQTT Message.
///
/// This represents the information passed in an MQTT PUBLISH packet.
/// It is the primary data transfer mechanism for the protocol, used for
/// both outbound publications and inbound deliveries.
///
/// With the `serde` feature the whole message serializes, including the
/// duplicate flag and packet identifier that [`dup`](Self::dup) and
/// [`msgid`](Self::msgid) report — both written by the protocol rather than
/// by the application. Every field is optional on the way in, taking a
/// default message's value when absent, so a message named in a
/// configuration file need only give the parts that matter.
#[derive(Debug, Default, Clone)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
pub struct Message {
    /// The message topic
    pub topic: String,
    /// The message payload
    pub payload: Bytes,
    /// The message quality of service
    pub qos: QoS,
    /// Whether this is a retain message
    pub retain: bool,
    /// The message properties
    pub props: Properties,
    /// Whether this is a duplicate
    pub(crate) dup: bool,
    /// The message identifier.
    pub(crate) msgid: Option<u16>,
}

impl Message {
    /// Creates a new message.
    ///
    /// # Arguments
    ///
    /// * `topic` The topic on which the message is published.
    /// * `payload` The binary payload of the message
    /// * `qos` The quality of service for message delivery, as a [`QoS`] value
    ///   (`QOS_0`, `QOS_1`, or `QOS_2`). To use an integer, convert it with
    ///   `QoS::try_from()`.
    pub fn new<S, V, Q>(topic: S, payload: V, qos: Q) -> Self
    where
        S: Into<String>,
        V: IntoPayload,
        Q: Into<QoS>,
    {
        Self {
            topic: topic.into(),
            payload: payload.into_payload(),
            qos: qos.into(),
            ..Self::default()
        }
    }

    /// Creates a new message that will be retained by the broker.
    ///
    /// # Arguments
    ///
    /// * `topic` The topic on which the message is published.
    /// * `payload` The binary payload of the message
    /// * `qos` The quality of service for message delivery, as a [`QoS`] value
    ///   (`QOS_0`, `QOS_1`, or `QOS_2`). To use an integer, convert it with
    ///   `QoS::try_from()`.
    pub fn new_retained<S, V, Q>(topic: S, payload: V, qos: Q) -> Self
    where
        S: Into<String>,
        V: IntoPayload,
        Q: Into<QoS>,
    {
        Self {
            retain: true,
            ..Self::new(topic, payload, qos)
        }
    }

    /// Gets the message topic.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Gets the message payload
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Gets the payload of the message as a string.
    ///
    /// This utilizes the "lossy" style of conversion from the std library.
    /// If the payload is valid UTF-8 data, this function will return a
    /// `Cow::Borrowed(&str)` with the corresponding `&str` slice. Otherwise,
    /// it will replace any invalid UTF-8 sequences with U+FFFD REPLACEMENT
    /// CHARACTER and return a `Cow::Owned(String)` with the result.
    ///
    /// This was `payload_str()` in v1.x. Use
    /// [`payload_str`](Self::payload_str) where the text matters, so that a
    /// payload that isn't UTF-8 is reported rather than altered.
    pub fn payload_str_lossy(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(self.payload())
    }

    /// Tries to get the payload of the message as a string slice.
    ///
    /// This only succeeds if the payload is valid UTF-8, and then borrows
    /// it without a copy. Otherwise it fails with [`Error::Utf8`], whose
    /// [`Utf8Error`](std::str::Utf8Error) says where the valid part ends.
    /// [`payload_str_lossy`](Self::payload_str_lossy) gives text for any
    /// payload.
    ///
    /// [`Error::Utf8`]: crate::Error::Utf8
    pub fn payload_str(&self) -> Result<&str> {
        Ok(str::from_utf8(self.payload())?)
    }

    /// Gets the QoS of the message.
    pub fn qos(&self) -> QoS {
        self.qos
    }

    /// Gets the retain flag of the message
    pub fn retain(&self) -> bool {
        self.retain
    }

    /// Gets the retain flag of the message.
    ///
    /// An alias of [`retain`](Self::retain), the name the specification uses
    /// for the flag. `retained` is kept from v1.x and matches the other Paho
    /// clients (C, C++, Java, Go).
    #[inline]
    pub fn retained(&self) -> bool {
        self.retain()
    }

    /// Gets the properties in the message
    pub fn properties(&self) -> &Properties {
        &self.props
    }

    /// The Subscription Identifiers of a received message: one for each of
    /// the client's subscriptions it matched that was made with an
    /// identifier, in the order the server sent them (v5).
    ///
    /// When a message matches several of the client's subscriptions, a
    /// server may send one copy carrying an identifier for each, or a copy
    /// per subscription (§3.3.4); in the first case
    /// `properties().get_subscription_identifier()` returns only the first. Empty for a message matched by no identified subscription,
    /// on v3, and for a message the application built.
    pub fn subscription_identifiers(&self) -> impl Iterator<Item = u32> + '_ {
        self.props
            .get_all(PropertyId::SubscriptionIdentifier)
            .filter_map(|p| match p {
                crate::Property::SubscriptionIdentifier(n) => Some(*n),
                _ => None,
            })
    }

    /// Gets the message identifier.
    pub fn msgid(&self) -> Option<u16> {
        self.msgid
    }

    /// Gets the value of the DUP flag.
    pub fn dup(&self) -> bool {
        self.dup
    }

    /// Checks the message for publishing, so that it can be tested before
    /// it is published. [`AsyncClient::try_publish`] and the calls built on
    /// it make the same checks, failing with the same error, wrapped in
    /// [`Error::Publish`] with the message handed back.
    ///
    /// - The topic must be a topic name (MQTT-4.7.3-1): no wildcards (`+`,
    ///   `#`), and no NUL (MQTT-1.5.4-2). It may be empty only with a Topic
    ///   Alias property, which stands in for it (MQTT v5 §3.3.2.3.4).
    /// - Each property must be one a PUBLISH may carry (§3.3.2.3); a Server
    ///   Keep Alive, say, belongs to a CONNACK.
    /// - It must not carry a Subscription Identifier. A server adds those to
    ///   the messages it sends; a client must not (MQTT-3.3.4-6). A received
    ///   message published on unchanged is the likely way to have one:
    ///   remove it first.
    ///
    /// Each fails with [`Error::InvalidArgument`].
    ///
    /// The values of the properties aren't checked here: the client reports
    /// an unusable Topic Alias as
    /// [`ReasonCode::TopicAliasInvalid`](crate::ReasonCode::TopicAliasInvalid),
    /// the code the specification gives it, which a check here would hide.
    /// What depends on the connection is checked when publishing: that a v3
    /// connection is given no properties, and the server's limits.
    ///
    /// A Will is a message too, but with rules of its own (it has no Topic
    /// Alias, so its topic can never be empty, and it takes Will
    /// properties); [`ConnectOptions::check`](crate::ConnectOptions::check)
    /// checks it.
    ///
    /// [`AsyncClient::try_publish`]: crate::AsyncClient::try_publish
    /// [`Error::Publish`]: crate::Error::Publish
    /// [`Error::InvalidArgument`]: crate::Error::InvalidArgument
    pub fn check(&self) -> Result<()> {
        use crate::Error;
        use paho_mqtt_codec::{PacketType, topic};

        let t = &self.topic;
        if t.contains('\0') || topic::has_wildcards(t) {
            return Err(Error::InvalidArgument(format!(
                "a topic name cannot hold a wildcard or a NUL (MQTT-4.7.3-1): {t:?}"
            )));
        }
        if t.is_empty() && !self.props.contains(PropertyId::TopicAlias) {
            return Err(Error::InvalidArgument(
                "a message needs a topic, or a Topic Alias to stand in for one".into(),
            ));
        }
        if self.props.check_context(PacketType::Publish).is_err() {
            return Err(Error::InvalidArgument(
                "the message properties hold one a PUBLISH cannot carry".into(),
            ));
        }
        if self.props.contains(PropertyId::SubscriptionIdentifier) {
            return Err(Error::InvalidArgument(
                "a published message cannot carry a Subscription Identifier (MQTT-3.3.4-6); \
                 remove it from a received message before publishing it on"
                    .into(),
            ));
        }
        Ok(())
    }
}

impl From<PublishPacket> for Message {
    fn from(pub_pkt: PublishPacket) -> Self {
        let id = match pub_pkt.qos {
            QoS::QoS0 => None,
            _ => Some(pub_pkt.packet_id.unwrap_or(0)),
        };
        Self {
            topic: pub_pkt.topic,
            payload: pub_pkt.payload,
            qos: pub_pkt.qos,
            retain: pub_pkt.retain,
            dup: pub_pkt.dup,
            msgid: id,
            props: pub_pkt.properties,
        }
    }
}

impl fmt::Display for Message {
    /// Formats the message for display
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.topic(), self.payload_str_lossy())
    }
}

/////////////////////////////////////////////////////////////////////////////

/// A trait that can be used for converting different types into the
/// payload of a [`Message`].
///
/// This exists so that a payload can be given as borrowed data. A message
/// payload is a [`Bytes`], which can only be built from a borrowed slice or
/// string when that borrow is `'static`, so a bound of `Into<Bytes>` would
/// reject the common cases of a byte-string literal (`b"data"`), a slice of
/// a local buffer (`&buf[..]`), or a `&str` taken from an owned `String`.
///
/// The impls for the owning types — [`Bytes`], `BytesMut`, `Vec<u8>`,
/// `String`, `Box<[u8]>`, `VecDeque<u8>`, `CString` and an owned [`Cow`] —
/// move the buffer and do not copy it. The impls for borrowed data
/// necessarily copy, including for a `&'static` slice, which
/// `Bytes::from_static` could have aliased. Pass an owned value where that
/// copy would matter.
///
/// The v1.x payload bound was `Into<Vec<u8>>`. Every standard-library type
/// it accepted is covered here, but a type of the application's own that
/// implements `Into<Vec<u8>>` (or `Into<Bytes>`) is not, since a blanket impl
/// would conflict with the ones above. Convert it first:
/// `Message::new(topic, Vec::<u8>::from(value), qos)`.
///
/// # Examples
///
/// ```
/// use paho_mqtt::{Message, QOS_1};
///
/// let buf = vec![0u8, 1, 2, 3];
/// let text = String::from("hello");
///
/// // All of these are accepted.
/// let _ = Message::new("data", b"literal", QOS_1);
/// let _ = Message::new("data", &buf[..], QOS_1);
/// let _ = Message::new("text", text.as_str(), QOS_1);
/// let _ = Message::new("text", text, QOS_1);
/// ```
pub trait IntoPayload {
    /// Converts the value into a message payload.
    fn into_payload(self) -> Bytes;
}

impl IntoPayload for Bytes {
    fn into_payload(self) -> Bytes {
        self
    }
}

impl IntoPayload for BytesMut {
    fn into_payload(self) -> Bytes {
        self.freeze()
    }
}

impl IntoPayload for Vec<u8> {
    fn into_payload(self) -> Bytes {
        Bytes::from(self)
    }
}

impl IntoPayload for String {
    fn into_payload(self) -> Bytes {
        Bytes::from(self)
    }
}

impl IntoPayload for Box<[u8]> {
    fn into_payload(self) -> Bytes {
        Bytes::from(self)
    }
}

impl IntoPayload for &[u8] {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}

impl IntoPayload for &mut [u8] {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}

impl<const N: usize> IntoPayload for [u8; N] {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(&self)
    }
}

impl<const N: usize> IntoPayload for &[u8; N] {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}

impl IntoPayload for &str {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(self.as_bytes())
    }
}

impl IntoPayload for Cow<'_, [u8]> {
    fn into_payload(self) -> Bytes {
        match self {
            Cow::Borrowed(v) => Bytes::copy_from_slice(v),
            Cow::Owned(v) => Bytes::from(v),
        }
    }
}

impl<const N: usize> IntoPayload for &mut [u8; N] {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}

/// Moves the deque's buffer into the payload, rearranging it in place if
/// its contents wrap around, as `Vec::from` does.
impl IntoPayload for VecDeque<u8> {
    fn into_payload(self) -> Bytes {
        Bytes::from(Vec::from(self))
    }
}

/// The string's bytes, without the trailing NUL, as `Vec::<u8>::from(CString)`
/// gives them. The buffer is moved, not copied.
impl IntoPayload for CString {
    fn into_payload(self) -> Bytes {
        Bytes::from(self.into_bytes())
    }
}

/// The string's bytes, without the trailing NUL.
impl IntoPayload for &CStr {
    fn into_payload(self) -> Bytes {
        Bytes::copy_from_slice(self.to_bytes())
    }
}

impl IntoPayload for Cow<'_, str> {
    fn into_payload(self) -> Bytes {
        match self {
            Cow::Borrowed(s) => Bytes::copy_from_slice(s.as_bytes()),
            Cow::Owned(s) => Bytes::from(s),
        }
    }
}

/////////////////////////////////////////////////////////////////////////////

/// Builder to create a new Message
#[derive(Debug, Default, Clone)]
pub struct MessageBuilder(Message);

impl MessageBuilder {
    /// Create a new message builder.
    ///
    /// The message starts with an empty topic and payload, no properties,
    /// the retain flag clear, and **QoS 0**. Note for anyone coming from
    /// v1.x of this library, where the default was QoS 1: a chain that does
    /// not call [`qos`](Self::qos) now publishes at most once, so the
    /// message is not acknowledged, persisted or re-sent.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the topic for the message
    ///
    /// # Arguments
    ///
    /// `topic` The topic on which the message should be published.
    pub fn topic<T: Into<String>>(mut self, topic: T) -> Self {
        self.0.topic = topic.into();
        self
    }

    /// Sets the payload for the message
    ///
    /// # Arguments
    ///
    /// `payload` The binary payload of the message
    pub fn payload<V: IntoPayload>(mut self, payload: V) -> Self {
        self.0.payload = payload.into_payload();
        self
    }

    /// Sets the Quality of Service for the message.
    ///
    /// The default is QoS 0 — see [`new`](Self::new).
    ///
    /// # Arguments
    ///
    /// `qos` The quality of service for the message.
    pub fn qos<Q: Into<QoS>>(mut self, qos: Q) -> Self {
        self.0.qos = qos.into();
        self
    }

    /// Sets whether or not the published message should be retained by the
    /// broker.
    ///
    /// # Arguments
    ///
    /// `retain` Set true if the message should be retained by the broker,
    ///          false if not.
    pub fn retain(mut self, retain: bool) -> Self {
        self.0.retain = retain;
        self
    }

    /// Sets whether the message should be retained by the broker.
    ///
    /// An alias of [`retain`](Self::retain), the name the specification uses
    /// for the flag. `retained` is kept from v1.x and matches the other Paho
    /// clients (C, C++, Java, Go).
    pub fn retained(self, retain: bool) -> Self {
        self.retain(retain)
    }

    /// Sets the collection of properties for the message.
    ///
    /// This replaces the whole collection, including any property a named
    /// setter has set. To merge properties into those already set instead,
    /// use [`insert_properties`](Self::insert_properties).
    ///
    /// # Arguments
    ///
    /// `props` The collection of properties to include with the message:
    /// anything that converts into [`Properties`] — a collection, `None` or
    /// `Some`, a [`PropertiesBuilder`](crate::PropertiesBuilder) without
    /// `finalize()`, or a `Vec`, array or slice of [`Property`].
    /// `None` clears them.
    pub fn properties<P>(mut self, props: P) -> Self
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
    /// message property, these are MQTT v5 only.
    pub fn insert_properties<P>(mut self, props: P) -> Self
    where
        P: Into<Properties>,
    {
        for prop in props.into() {
            self.0.props.insert(prop);
        }
        self
    }

    /// Sets how long the server may hold the message for a subscriber
    /// before discarding it: the v5 Message Expiry Interval.
    ///
    /// The property carries whole seconds, so a fractional second is rounded
    /// up, and a duration of more than `u32::MAX` seconds (about 136 years)
    /// is sent as `u32::MAX`. Without it, the message does not expire. A
    /// server forwarding the message sets the property to the time that
    /// remains.
    ///
    /// Like the other property setters here, this replaces a Message Expiry
    /// Interval already set, should be called after
    /// [`properties`](Self::properties), which replaces the whole collection,
    /// and is MQTT v5 only: on a v3 connection the publish fails with
    /// [`Error::WrongMqttVersion`](crate::Error::WrongMqttVersion).
    pub fn message_expiry(self, expiry: Duration) -> Self {
        let secs = expiry
            .as_secs()
            .saturating_add(u64::from(expiry.subsec_nanos() != 0));
        self.message_expiry_interval(u32::try_from(secs).unwrap_or(u32::MAX))
    }

    /// Sets how long the server may hold the message for a subscriber, in
    /// seconds: the v5 Message Expiry Interval.
    ///
    /// As with [`message_expiry`](Self::message_expiry), this replaces a
    /// Message Expiry Interval already set, should be called after
    /// [`properties`](Self::properties), and is MQTT v5 only.
    pub fn message_expiry_interval(mut self, secs: u32) -> Self {
        self.0.props.insert(Property::MessageExpiryInterval(secs));
        self
    }

    /// Sets the message expiry to a number of minutes.
    ///
    /// The same as [`message_expiry_interval`](Self::message_expiry_interval)
    /// with `minutes * 60` seconds, saturating at `u32::MAX`.
    pub fn message_expiry_minutes(self, minutes: u32) -> Self {
        self.message_expiry_interval(minutes.saturating_mul(60))
    }

    /// Sets the message expiry to a number of hours.
    ///
    /// The same as [`message_expiry_interval`](Self::message_expiry_interval)
    /// with `hours * 3600` seconds, saturating at `u32::MAX`.
    pub fn message_expiry_hours(self, hours: u32) -> Self {
        self.message_expiry_interval(hours.saturating_mul(3600))
    }

    /// Sets the message expiry to a number of days.
    ///
    /// The same as [`message_expiry_interval`](Self::message_expiry_interval)
    /// with `days * 86_400` seconds, saturating at `u32::MAX`.
    pub fn message_expiry_days(self, days: u32) -> Self {
        self.message_expiry_interval(days.saturating_mul(86_400))
    }

    /// Sets the content type of the payload, by convention a MIME type such
    /// as `"application/json"`: the v5 Content Type.
    ///
    /// Replaces a content type already set; see
    /// [`message_expiry`](Self::message_expiry) for what the property
    /// setters have in common.
    pub fn content_type<S: Into<String>>(mut self, content_type: S) -> Self {
        self.0
            .props
            .insert(Property::ContentType(content_type.into()));
        self
    }

    /// Sets the topic a response to this message should be published to:
    /// the v5 Response Topic, which marks the message as a request.
    ///
    /// Replaces a response topic already set; see
    /// [`message_expiry`](Self::message_expiry) for what the property
    /// setters have in common.
    pub fn response_topic<S: Into<String>>(mut self, topic: S) -> Self {
        self.0.props.insert(Property::ResponseTopic(topic.into()));
        self
    }

    /// Sets the data a requester uses to match a response to its request:
    /// the v5 Correlation Data. A responder copies it into its reply.
    ///
    /// Replaces correlation data already set; see
    /// [`message_expiry`](Self::message_expiry) for what the property
    /// setters have in common.
    pub fn correlation_data<B: Into<Bytes>>(mut self, data: B) -> Self {
        self.0.props.insert(Property::CorrelationData(data.into()));
        self
    }

    /// Marks the payload as UTF-8 text, or not: the v5 Payload Format
    /// Indicator.
    ///
    /// `true` sends the indicator as 1, UTF-8. `false` removes it, since
    /// leaving it out already means unspecified bytes. The client does not
    /// check the payload; a receiver may refuse one marked UTF-8 that is
    /// not, with reason code Payload Format Invalid (§3.3.2.3.2). See
    /// [`message_expiry`](Self::message_expiry) for what the property
    /// setters have in common.
    pub fn payload_format_utf8(mut self, utf8: bool) -> Self {
        if utf8 {
            self.0.props.insert(Property::PayloadFormatIndicator(1));
        } else {
            self.0.props.remove(PropertyId::PayloadFormatIndicator);
        }
        self
    }

    /// Adds a user property, a name-value pair the application defines.
    ///
    /// Unlike the other property setters this adds rather than replaces:
    /// user properties may repeat, even with the same name, and are kept in
    /// order. It is MQTT v5 only, and should be called after
    /// [`properties`](Self::properties), which replaces the whole
    /// collection. To replace the value of one already set instead, use
    /// [`insert_user`](Self::insert_user).
    pub fn user_property<K, V>(mut self, key: K, val: V) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.0.props.push_user(key, val);
        self
    }

    /// Sets a user property to the message, replacing the value of one with the same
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
    pub fn insert_user<K, V>(mut self, key: K, val: V) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.0.props.insert_user(key, val);
        self
    }

    /// Finalize the builder to create the message.
    pub fn finalize(self) -> Message {
        self.0
    }
}

/// Finalizes a builder into the message it built, the same as
/// [`MessageBuilder::finalize`].
impl From<MessageBuilder> for Message {
    fn from(builder: MessageBuilder) -> Self {
        builder.finalize()
    }
}

/// Lets a builder stand in for an optional message, so that a parameter
/// taking `Into<Option<Message>>`, such as
/// [`ConnectOptionsBuilder::will_message`](crate::ConnectOptionsBuilder::will_message),
/// accepts it without `finalize()`.
///
/// `Into` does not chain, so the impl above does not reach
/// `Option<Message>` on its own; the standard library's `From<T> for
/// Option<T>` covers a finished [`Message`].
impl From<MessageBuilder> for Option<Message> {
    fn from(builder: MessageBuilder) -> Self {
        Some(builder.finalize())
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    /// The topic must be a topic name, empty only with a Topic Alias; the
    /// properties must be ones a PUBLISH carries, and not a Subscription
    /// Identifier.
    #[test]
    fn test_check() {
        use crate::{Error, Property};
        let invalid = |msg: &Message, what: &str| matches!(msg.check(), Err(Error::InvalidArgument(ref m)) if m.contains(what));
        let with = |topic: &str, props: Vec<Property>| {
            let mut msg = Message::new(topic, "x", QoS::QoS1);
            for p in props {
                msg.props.push(p);
            }
            msg
        };

        assert!(Message::new("a/b", "x", QoS::QoS0).check().is_ok());
        for topic in ["a/#", "#", "a/+", "a\0b"] {
            assert!(invalid(&with(topic, vec![]), "topic name"), "{topic:?}");
        }
        assert!(invalid(&with("", vec![]), "Topic Alias"));
        assert!(with("", vec![Property::TopicAlias(3)]).check().is_ok());

        for prop in [
            Property::ServerKeepAlive(1),
            Property::SessionExpiryInterval(1),
        ] {
            assert!(
                invalid(&with("a", vec![prop.clone()]), "PUBLISH cannot carry"),
                "{prop:?}"
            );
        }
        assert!(invalid(
            &with("a", vec![Property::SubscriptionIdentifier(4)]),
            "Subscription Identifier"
        ));

        // A PUBLISH's own properties pass, even with values the session
        // judges (a Topic Alias of 0 is its to report).
        let ok = with(
            "a",
            vec![
                Property::MessageExpiryInterval(60),
                Property::ContentType("text/plain".into()),
                Property::ResponseTopic("r".into()),
                Property::UserProperty("k".into(), "v".into()),
                Property::TopicAlias(0),
            ],
        );
        assert!(ok.check().is_ok());
    }

    const TOPIC: &str = "test";
    const PAYLOAD: &[u8] = b"Hello world";
    const QOS: QoS = QoS::ExactlyOnce;

    /// Everything the accessors report survives a serde round trip,
    /// including the two protocol fields the application does not set.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_round_trip() {
        let mut props = Properties::new();
        props.push_user("k", "v");
        let msg = MessageBuilder::new()
            .topic(TOPIC)
            .payload(PAYLOAD)
            .qos(QOS)
            .retain(true)
            .properties(props)
            .finalize();

        let json = serde_json::to_string(&msg).unwrap();
        let back: Message = serde_json::from_str(&json).unwrap();

        assert_eq!(back.topic(), msg.topic());
        assert_eq!(back.payload(), msg.payload());
        assert_eq!(back.qos(), msg.qos());
        assert_eq!(back.retain(), msg.retain());
        assert_eq!(back.properties().get_user("k"), Some("v"));
        assert_eq!(back.dup(), msg.dup());
        assert_eq!(back.msgid(), msg.msgid());
    }

    /// The QoS is written in the codec's own spelling, and read back from
    /// either that or the v0.14 word form.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_qos_spelling() {
        let msg = Message::new(TOPIC, PAYLOAD, QoS::AtLeastOnce);
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains(r#""qos":"QoS1""#), "{json}");

        let back: Message = serde_json::from_str(
            r#"{"topic":"t","payload":[],"qos":"AtLeastOnce","retain":false,"props":[]}"#,
        )
        .unwrap();
        assert_eq!(back.qos(), QoS::QoS1);
    }

    /// `dup` and `msgid` belong to the protocol, not the application, so a
    /// representation without them is still a message — as is one that names
    /// only the parts a configuration file would.
    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_without_the_protocol_fields() {
        let json = r#"{"topic":"t","payload":[104,105],"qos":"QoS0","retain":false,"props":[]}"#;
        let msg: Message = serde_json::from_str(json).unwrap();
        assert_eq!(msg.topic(), "t");
        assert_eq!(msg.payload(), b"hi");
        assert!(!msg.dup());
        assert_eq!(msg.msgid(), None);

        let msg: Message = serde_json::from_str(r#"{"topic":"lwt"}"#).unwrap();
        assert_eq!(msg.topic(), "lwt");
        assert!(msg.payload().is_empty());
        assert_eq!(msg.qos(), QoS::default());
        assert!(!msg.retain());
        assert!(msg.properties().is_empty());
    }

    // Determine that a message can be sent across threads.
    #[test]
    fn test_message_send() {
        let msg = Message::new(TOPIC, PAYLOAD, QOS);
        let thr = thread::spawn(move || {
            assert_eq!(TOPIC, msg.topic());
            assert_eq!(PAYLOAD, msg.payload());
            assert_eq!(QOS, msg.qos());
        });
        thr.join().unwrap();
    }

    // Every shape of payload v0.14 accepted through `Into<Vec<u8>>` must be
    // accepted here, including the borrowed ones that `Into<Bytes>` refused:
    // a byte-string literal, a slice of a local buffer, and a `&str` that
    // isn't `'static`. This test is mostly a compile-time proof.
    #[test]
    fn test_payload_conversions() {
        // Builds the message as an application would, and hands back the
        // payload so the conversion can be checked.
        fn payload_of<V: IntoPayload>(payload: V) -> Bytes {
            Message::new("t", payload, QOS).payload
        }

        let owned = vec![1u8, 2, 3];
        let text = String::from("abc");
        let mut scratch = [1u8, 2, 3];
        let abc = &b"abc"[..];
        let num = &[1u8, 2, 3][..];

        // Borrowed, and none of it `'static`: these are what `Into<Bytes>`
        // refused.
        assert_eq!(payload_of(b"abc"), abc);
        assert_eq!(payload_of(*b"abc"), abc);
        assert_eq!(payload_of(&owned[..]), num);
        assert_eq!(payload_of(&mut scratch[..]), num);
        assert_eq!(payload_of(text.as_str()), abc);
        assert_eq!(payload_of("abc"), abc);
        assert_eq!(payload_of(Cow::Borrowed("abc")), abc);
        assert_eq!(payload_of(Cow::Borrowed(num)), num);
        let scratch_arr: &mut [u8; 3] = &mut scratch;
        assert_eq!(payload_of(scratch_arr), num);
        let cstr = CString::new("abc").unwrap();
        assert_eq!(payload_of(cstr.as_c_str()), abc);

        // Owning.
        assert_eq!(payload_of(Cow::<[u8]>::Owned(owned.clone())), num);
        assert_eq!(payload_of(Cow::<str>::Owned(text.clone())), abc);
        assert_eq!(payload_of(owned.clone().into_boxed_slice()), num);
        assert_eq!(payload_of(text.clone()), abc);
        assert_eq!(payload_of(Bytes::from_static(b"abc")), abc);
        assert_eq!(payload_of(BytesMut::from(abc)), abc);
        assert_eq!(payload_of(VecDeque::from(owned.clone())), num);
        assert_eq!(payload_of(cstr), abc);
        assert_eq!(payload_of(owned), num);

        // The builder and the retained constructor take the same set.
        assert_eq!(
            MessageBuilder::new()
                .topic("t")
                .payload(&text[..])
                .finalize()
                .payload,
            abc
        );
        assert_eq!(Message::new_retained("t", b"abc", QOS).payload, abc);
    }

    // An owned buffer must be moved into the payload, not copied. The `Bytes`
    // impl is the identity, so the payload aliases the same allocation.
    #[test]
    fn test_owned_payload_is_not_copied() {
        let src = Bytes::from(vec![9u8; 64]);
        let addr = src.as_ptr();
        let msg = Message::new("t", src, QOS);
        assert_eq!(msg.payload().as_ptr(), addr);
    }

    // A UTF-8 payload is lent as a `&str` over the payload itself, with no
    // copy, and an empty payload is the empty string.
    #[test]
    fn test_payload_str() {
        let msg = Message::new(TOPIC, PAYLOAD, QOS);
        let s = msg.payload_str().unwrap();
        assert_eq!(s, "Hello world");
        assert_eq!(s.as_ptr(), msg.payload().as_ptr());

        let msg = Message::new(TOPIC, "größe €", QOS);
        assert_eq!(msg.payload_str().unwrap(), "größe €");

        let msg = Message::new(TOPIC, Vec::new(), QOS);
        assert_eq!(msg.payload_str().unwrap(), "");
    }

    // A payload that isn't UTF-8 is an `Error::Utf8`, which says where the
    // valid part ends; it is never altered or truncated to fit.
    #[test]
    fn test_payload_str_not_utf8() {
        let msg = Message::new(TOPIC, b"ok\xffno", QOS);
        match msg.payload_str() {
            Err(crate::Error::Utf8(err)) => assert_eq!(err.valid_up_to(), 2),
            res => panic!("expected Error::Utf8, got {res:?}"),
        }

        // A multi-byte character cut short at the end is refused too.
        let msg = Message::new(TOPIC, &"€".as_bytes()[..2], QOS);
        assert!(matches!(msg.payload_str(), Err(crate::Error::Utf8(_))));
    }

    // The lossy form borrows a UTF-8 payload as `payload_str` does, and
    // replaces each invalid sequence in any other with U+FFFD in a copy.
    #[test]
    fn test_payload_str_lossy() {
        let msg = Message::new(TOPIC, PAYLOAD, QOS);
        let s = msg.payload_str_lossy();
        assert!(matches!(s, Cow::Borrowed(_)));
        assert_eq!(s, "Hello world");

        let msg = Message::new(TOPIC, b"ok\xffno", QOS);
        let s = msg.payload_str_lossy();
        assert!(matches!(s, Cow::Owned(_)));
        assert_eq!(s, "ok\u{FFFD}no");

        // `Display` uses the lossy form, so any message can be printed.
        assert_eq!(msg.to_string(), "test: ok\u{FFFD}no");
    }

    /// `insert_user` replaces the value of a user property with the key, in
    /// place, and adds one with a new key.
    #[test]
    fn test_builder_insert_user() {
        let msg = MessageBuilder::new()
            .topic("t")
            .user_property("a", "1")
            .user_property("b", "2")
            .insert_user("a", "3")
            .insert_user("c", "4")
            .finalize();
        let users: Vec<_> = msg.properties().user_iter().collect();
        assert_eq!(users, [("a", "3"), ("b", "2"), ("c", "4")]);
    }

    /// `insert_properties` merges into what the named setters set, where
    /// `properties` would replace it.
    #[test]
    fn test_builder_insert_properties_merges() {
        let msg = MessageBuilder::new()
            .topic("t")
            .content_type("text/plain")
            .message_expiry(Duration::from_secs(30))
            .insert_properties(vec![
                Property::MessageExpiryInterval(60),
                Property::ResponseTopic("r".into()),
            ])
            .finalize();
        let ids: Vec<_> = msg.props.iter().map(Property::property_id).collect();
        assert_eq!(
            ids,
            [
                PropertyId::ContentType,
                PropertyId::MessageExpiryInterval,
                PropertyId::ResponseTopic
            ]
        );
        assert_eq!(msg.props.get_message_expiry_interval(), Some(60));
        assert_eq!(msg.props.get_content_type().as_deref(), Some("text/plain"));

        let msg = MessageBuilder::new()
            .topic("t")
            .content_type("text/plain")
            .properties(vec![Property::ResponseTopic("r".into())])
            .finalize();
        assert_eq!(msg.props.get_content_type(), None);
    }

    #[test]
    fn test_builder_property_setters() {
        let msg = MessageBuilder::new()
            .topic("req/x")
            .payload("{}")
            .message_expiry(Duration::from_millis(1500))
            .content_type("application/json")
            .response_topic("replies/me")
            .correlation_data(&b"42"[..])
            .payload_format_utf8(true)
            .user_property("trace-id", "abc")
            .user_property("trace-id", "def")
            .finalize();

        let p = msg.properties();
        assert_eq!(p.get_message_expiry_interval(), Some(2), "rounded up");
        assert_eq!(p.get_content_type().as_deref(), Some("application/json"));
        assert_eq!(p.get_response_topic().as_deref(), Some("replies/me"));
        assert_eq!(p.get_correlation_data().as_deref(), Some(&b"42"[..]));
        assert_eq!(p.get_payload_format_indicator(), Some(1));
        let users: Vec<_> = p.user_iter().collect();
        assert_eq!(users, [("trace-id", "abc"), ("trace-id", "def")]);
        assert!(p.is_valid());
    }

    #[test]
    fn test_builder_property_setters_replace() {
        let msg = MessageBuilder::new()
            .topic("t")
            .message_expiry(Duration::from_secs(10))
            .message_expiry(Duration::MAX)
            .content_type("text/plain")
            .content_type("application/json")
            .response_topic("a")
            .response_topic("b")
            .correlation_data(vec![1u8])
            .correlation_data(vec![2u8])
            .payload_format_utf8(true)
            .payload_format_utf8(false)
            .finalize();

        let p = msg.properties();
        assert_eq!(p.len(), 4);
        assert_eq!(p.get_message_expiry_interval(), Some(u32::MAX));
        assert_eq!(p.get_content_type().as_deref(), Some("application/json"));
        assert_eq!(p.get_response_topic().as_deref(), Some("b"));
        assert_eq!(p.get_correlation_data().as_deref(), Some(&[2u8][..]));
        assert_eq!(p.get_payload_format_indicator(), None);
        assert!(p.is_valid());
    }

    #[test]
    fn test_builder_message_expiry_units() {
        let secs = |b: MessageBuilder| b.finalize().props.get_message_expiry_interval();

        assert_eq!(
            secs(MessageBuilder::new().message_expiry_interval(90)),
            Some(90)
        );
        assert_eq!(
            secs(MessageBuilder::new().message_expiry_minutes(5)),
            Some(300)
        );
        assert_eq!(
            secs(MessageBuilder::new().message_expiry_hours(1)),
            Some(3600)
        );
        assert_eq!(
            secs(MessageBuilder::new().message_expiry_days(1)),
            Some(86_400)
        );
        assert_eq!(
            secs(MessageBuilder::new().message_expiry_days(50_000)),
            Some(u32::MAX)
        );
        assert_eq!(
            secs(MessageBuilder::new().message_expiry_minutes(u32::MAX)),
            Some(u32::MAX)
        );

        // They replace one another, and message_expiry, whichever is used.
        let msg = MessageBuilder::new()
            .message_expiry(Duration::from_secs(5))
            .message_expiry_days(1)
            .message_expiry_minutes(2)
            .finalize();
        assert_eq!(msg.props.get_message_expiry_interval(), Some(120));
        assert_eq!(msg.props.len(), 1);
        assert!(msg.props.is_valid());
    }

    #[test]
    fn test_from_builder() {
        let bld = MessageBuilder::new()
            .topic("t")
            .payload("hello")
            .qos(QoS::AtLeastOnce)
            .content_type("text/plain");
        let msg: Message = bld.into();
        assert_eq!(msg.topic(), "t");
        assert_eq!(msg.payload(), b"hello");
        assert_eq!(msg.qos(), QoS::AtLeastOnce);
        assert_eq!(
            msg.properties().get_content_type().as_deref(),
            Some("text/plain")
        );
    }

    #[test]
    fn test_builder_into_optional_message() {
        let opt: Option<Message> = MessageBuilder::new().topic("will").payload("gone").into();
        let msg = opt.expect("Some");
        assert_eq!(msg.topic(), "will");
        assert_eq!(msg.payload(), b"gone");
    }

    #[test]
    fn test_subscription_identifiers() {
        use crate::Property;

        let msg = Message::new("t", "x", QoS::AtMostOnce);
        assert_eq!(msg.subscription_identifiers().count(), 0);

        let mut msg = Message::new("t", "x", QoS::AtMostOnce);
        msg.props.push(Property::SubscriptionIdentifier(3));
        msg.props.push(Property::ContentType("text/plain".into()));
        msg.props.push(Property::SubscriptionIdentifier(7));
        let ids: Vec<u32> = msg.subscription_identifiers().collect();
        assert_eq!(ids, [3, 7]);
        assert_eq!(msg.properties().get_subscription_identifier(), Some(3));
    }
}
