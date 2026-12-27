// paho-mqtt/src/topic.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

/*******************************************************************************
 * Copyright (c) 2017-2025 Frank Pagliughi <fpagliughi@mindspring.com>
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

//! Objects for manipulating and checking message topics.
//!

#[cfg(any(feature = "tokio", feature = "smol"))]
use crate::{
    AsyncClient, Client, DeliveryToken, Message, MessageBuilder, Properties, Property, QoS,
    SubscribeOptions, SubscribeResponse, token::SubscribeToken,
};
use crate::{Error, Result};
use std::{fmt, str::FromStr};

/////////////////////////////////////////////////////////////////////////////
//                              Topic
/////////////////////////////////////////////////////////////////////////////

/// A topic destination for messages.
///
/// This keeps message parameters for repeatedly publishing to the same
/// topic on a server.
#[cfg(any(feature = "tokio", feature = "smol"))]
pub struct Topic<'a> {
    /// Reference to the broker that will receive the messages.
    cli: &'a AsyncClient,
    /// The topic on which to publish the messages.
    topic: String,
    /// The QoS level to publish the messages.
    qos: QoS,
    /// Whether the last message should be retained by the broker.
    retained: bool,
    /// The topic alias.
    /// If this is non-zero is it sent in place of the string topic name.
    alias: u16,
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl<'a> Topic<'a> {
    /// Creates a new topic object for publishing messages.
    ///
    /// # Arguments
    ///
    /// * `cli` The client used to publish the messages.
    /// * `topic` The topic on which to publish the messages
    /// * `qos` The quality of service for messages
    ///
    pub fn new<T, Q>(cli: &'a AsyncClient, topic: T, qos: Q) -> Self
    where
        T: Into<String>,
        Q: Into<QoS>,
    {
        Topic {
            cli,
            topic: topic.into(),
            qos: qos.into(),
            retained: false,
            alias: 0,
        }
    }

    /// Creates a new topic object for publishing retain messages.
    ///
    /// # Arguments
    ///
    /// * `cli` The client used to publish the messages.
    /// * `topic` The topic on which to publish the messages
    /// * `qos` The quality of service for messages
    ///
    pub fn new_retained<T, Q>(cli: &'a AsyncClient, topic: T, qos: Q) -> Self
    where
        T: Into<String>,
        Q: Into<QoS>,
    {
        Topic {
            cli,
            topic: topic.into(),
            qos: qos.into(),
            retained: true,
            alias: 0,
        }
    }

    /// Create a message for the topic using the supplied payload.
    ///
    /// If `inc_topic` is true, this will create a message containing the
    /// string topic whether or not the alias is set. This would be done
    /// to set the topic alias on the server.
    ///
    /// If `inc_topic` is false, then the topic will be left blank if the
    /// alias is set, and the topic alias property will be added to the
    /// message.
    pub fn create_message_with_topic<V>(&self, payload: V, inc_topic: bool) -> Message
    where
        V: crate::message::IntoPayload,
    {
        let mut bld = MessageBuilder::new()
            .payload(payload)
            .qos(self.qos)
            .retain(self.retained);

        if self.alias == 0 || inc_topic {
            bld = bld.topic(&self.topic);
        }

        if self.alias != 0 {
            let mut props = Properties::new();
            // The alias is the application's; `try_push` keeps a rejected one
            // out of the message rather than leaving a list that cannot
            // encode. A zero is already excluded above, so this cannot fail
            // today — but a message with no alias beats one that cannot be
            // sent, so the error is swallowed deliberately rather than
            // ignored by construction.
            if props.try_push(Property::TopicAlias(self.alias)).is_ok() {
                bld = bld.properties(props);
            }
        }

        bld.finalize()
    }

    /// Create a message for the topic using the supplied payload
    ///
    pub fn create_message<V>(&self, payload: V) -> Message
    where
        V: crate::message::IntoPayload,
    {
        self.create_message_with_topic(payload, false)
    }

    /// Subscribe to the topic.
    pub fn subscribe(&self) -> SubscribeToken {
        self.cli.subscribe(self.topic.clone(), self.qos)
    }

    /// Subscribe to the topic with subscription options.
    pub fn subscribe_with_options<T, P>(&self, opts: T, props: P) -> SubscribeToken
    where
        T: Into<SubscribeOptions>,
        P: Into<Properties>,
    {
        self.cli
            .subscribe_with_options(self.topic.clone(), self.qos, opts, props)
    }

    /// Publish a message on the topic.
    ///
    /// If a topic alias was previously sent, this will use the integer alias
    /// property instead of sending the topic string.
    /// Topic aliases are only applicable for MQTT v5 connections.
    ///
    /// # Arguments
    ///
    /// * `payload` The payload of the message
    ///
    pub fn publish<V>(&self, payload: V) -> DeliveryToken
    where
        V: crate::message::IntoPayload,
    {
        let msg = self.create_message(payload);
        self.cli.publish(msg)
    }

    /// Attempts to publish a message on the topic, but returns an error
    /// immediately if there's a problem creating or queuing the message for
    /// transmission.
    ///
    /// If a topic alias was previously sent, this will use the integer alias
    /// property instead of sending the topic string.
    /// Topic aliases are only applicable for MQTT v5 connections.
    ///
    /// # Arguments
    ///
    /// * `payload` The payload of the message
    ///
    /// Returns [`Error::Publish`] on failure, holding
    /// the cause and the complete message.
    pub fn try_publish<V>(&self, payload: V) -> Result<DeliveryToken>
    where
        V: crate::message::IntoPayload,
    {
        let msg = self.create_message(payload);
        self.cli.try_publish(msg)
    }

    /// Publish a message with a topic alias.
    ///
    /// This publishes the message with a topic alias property to set the
    /// alias at the broker. After calling this, the object keeps the
    /// alias and uses it for subsequent publishes instead of sending the
    /// full topic string.
    ///
    /// Note that using an alias is only valid with an MQTT v5 connection,
    /// and the value must be in the range of 1 - TopicAliasMaximum as the
    /// broker reported in the CONNACK packet. An alias outside that range
    /// is refused before the message is sent: the delivery token fails with
    /// [`Error::ReasonCode`] carrying
    /// [`ReasonCode::TopicAliasInvalid`](crate::ReasonCode),
    /// leaving the connection intact.
    ///
    /// The server forgets an alias when the connection ends, but there is
    /// no need to reset it on a reconnect: the client sends the topic name
    /// with the next publish that uses the alias, setting it up again on
    /// the new connection. Messages that were in flight are re-sent with
    /// the topic name and no alias.
    ///
    /// This can be called a second time to change the alias setting.
    /// Using an alias of zero on a subsequent call instructs this object to
    /// stop using the alias and publish with the topic name.
    ///
    /// # Arguments
    ///
    /// * `alias` The integer alias to use for subsequent message publishing.
    ///   This must be in the range 1 - `TopicAliasMaximum` as reported by
    ///   the server in the CONNACK package. Using a value of zero
    ///   instructs this object to stop using the alias and go back to
    ///   publishing with the string topic name.
    /// * `payload` The payload of the message
    ///
    pub fn publish_with_alias<V>(&mut self, alias: u16, payload: V) -> DeliveryToken
    where
        V: crate::message::IntoPayload,
    {
        self.alias = alias;

        let msg = self.create_message_with_topic(payload, true);
        self.cli.publish(msg)
    }

    /// Attempts to publish a message on the topic using and setting a new topic
    /// alias, but returns an error immediately if there's a problem creating or
    /// queuing the message for transmission.
    ///
    /// See [`publish_with_alias()`](Self::publish_with_alias) for more information.
    ///
    /// Returns [`Error::Publish`] on failure, holding
    /// the cause and the complete message.
    pub fn try_publish_with_alias<V>(&mut self, alias: u16, payload: V) -> Result<DeliveryToken>
    where
        V: crate::message::IntoPayload,
    {
        self.alias = alias;

        let msg = self.create_message_with_topic(payload, true);
        self.cli.try_publish(msg)
    }

    /// Gets the alias for the topic, if any.
    pub fn alias(&self) -> Option<u16> {
        match self.alias {
            0 => None,
            val => Some(val),
        }
    }

    /// Removes the alias, if any, from the topic.
    ///
    /// After removing the alias, published messages contain the full string
    /// topic. The alias mapping remains on the server though. The alias
    /// number can  be reused by assigning to a different topic, but the
    /// only way to remove it is to disconnect the client.
    pub fn remove_alias(&mut self) {
        self.alias = 0;
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              SyncTopic
/////////////////////////////////////////////////////////////////////////////

/// A topic destination for messages.
///
/// This keeps message parameters for repeatedly publishing to the same
/// topic on a server.
#[cfg(any(feature = "tokio", feature = "smol"))]
pub struct SyncTopic<'a> {
    cli: &'a Client,
    topic: Topic<'a>,
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl<'a> SyncTopic<'a> {
    /// Creates a new topic object for publishing messages.
    ///
    /// # Arguments
    ///
    /// * `cli` The client used to publish the messages.
    /// * `topic` The topic on which to publish the messages
    /// * `qos` The quality of service for messages
    ///
    pub fn new<T, Q>(cli: &'a Client, topic: T, qos: Q) -> Self
    where
        T: Into<String>,
        Q: Into<QoS>,
    {
        Self {
            cli,
            topic: Topic::new(&cli.cli, topic, qos),
        }
    }

    /// Creates a new topic object for publishing messages.
    ///
    /// # Arguments
    ///
    /// * `cli` The client used to publish the messages.
    /// * `topic` The topic on which to publish the messages
    /// * `qos` The quality of service for messages
    ///
    pub fn new_retained<T, Q>(cli: &'a Client, topic: T, qos: Q) -> Self
    where
        T: Into<String>,
        Q: Into<QoS>,
    {
        Self {
            cli,
            topic: Topic::new_retained(&cli.cli, topic, qos),
        }
    }

    /// Create a message for the topic using the supplied payload
    pub fn create_message<V>(&self, payload: V) -> Message
    where
        V: crate::message::IntoPayload,
    {
        self.topic.create_message(payload)
    }

    /// Subscribe to the topic.
    pub fn subscribe(&self) -> Result<SubscribeResponse> {
        self.cli.subscribe(&self.topic.topic, self.topic.qos)
    }

    /// Subscribe to the topic with subscription options.
    pub fn subscribe_with_options<T, P>(&self, opts: T, props: P) -> Result<SubscribeResponse>
    where
        T: Into<SubscribeOptions>,
        P: Into<Properties>,
    {
        self.cli
            .subscribe_with_options(&self.topic.topic, self.topic.qos, opts, props)
    }

    /// Publish a message on the topic.
    ///
    /// If a topic alias was previously sent, this will use the integer alias
    /// property instead of sending the topic string.
    /// Topic aliases are only applicable for MQTT v5 connections.
    ///
    /// # Arguments
    ///
    /// * `payload` The payload of the message
    ///
    pub fn publish<V>(&self, payload: V) -> Result<()>
    where
        V: crate::message::IntoPayload,
    {
        let msg = self.create_message(payload);
        self.cli.publish(msg).map(|_| ())
    }

    /// Publish a message with a topic alias.
    ///
    /// This publishes the message with a topic alias property to set the
    /// alias at the broker. After calling this, the object keeps the
    /// alias and uses it for subsequent publishes instead of sending the
    /// full topic string.
    ///
    /// Note that using an alias is only valid with an MQTT v5 connection,
    /// and the value must be in the range of 1 - TopicAliasMaximum as the
    /// broker reported in the CONNACK packet. An alias outside that range
    /// is refused before the message is sent: the delivery token fails with
    /// [`Error::ReasonCode`] carrying
    /// [`ReasonCode::TopicAliasInvalid`](crate::ReasonCode),
    /// leaving the connection intact.
    ///
    /// The server forgets an alias when the connection ends, but there is
    /// no need to reset it on a reconnect: the client sends the topic name
    /// with the next publish that uses the alias, setting it up again on
    /// the new connection. Messages that were in flight are re-sent with
    /// the topic name and no alias.
    ///
    /// This can be called a second time to change the alias setting.
    /// Using an alias of zero on a subsequent call instructs this object to
    /// stop using the alias and publish with the topic name.
    ///
    /// # Arguments
    ///
    /// * `alias` The integer alias to use for subsequent message publishing.
    ///   This must be in the range 1 - `TopicAliasMaximum` as reported by
    ///   the server in the CONNACK package. Using a value of zero
    ///   instructs this object to stop using the alias and go back to
    ///   publishing with the string topic name.
    /// * `payload` The payload of the message
    ///
    pub fn publish_with_alias<V>(&mut self, alias: u16, payload: V) -> Result<()>
    where
        V: crate::message::IntoPayload,
    {
        self.topic.alias = alias;

        let msg = self.topic.create_message_with_topic(payload, true);
        self.cli.publish(msg).map(|_| ())
    }

    /// Gets the alias for the topic, if any.
    pub fn alias(&self) -> Option<u16> {
        self.topic.alias()
    }

    /// Removes the alias, if any, from the topic.
    ///
    /// After removing the alias, published messages contain the full string
    /// topic. The alias mapping remains on the server though. The alias
    /// number can  be reused by assigning to a different topic, but the
    /// only way to remove it is to disconnect the client.
    pub fn remove_alias(&mut self) {
        self.topic.remove_alias();
    }
}

/////////////////////////////////////////////////////////////////////////////
//                          TopicFilter
/////////////////////////////////////////////////////////////////////////////

/// Checks whether an MQTT topic filter is valid (§4.7).
///
/// Rules:
/// - Must not be empty.
/// - Must not contain the null character (`\0`).
/// - `+` (single-level wildcard) must occupy an entire level by itself.
/// - `#` (multi-level wildcard) must be the last character and must be
///   either the only character or preceded by `/`.
/// - A shared subscription, `$share/{ShareName}/{filter}`, must be
///   well formed: a non-empty share name containing no `/`, `+`, or `#`,
///   followed by a filter obeying the rules above.
///
/// This is the check the codec applies when an MQTT v5 SUBSCRIBE or
/// UNSUBSCRIBE is encoded, so a filter accepted here will not be rejected
/// on the way out. On v3.1 and v3.1.1, where `$share` has no special
/// meaning, the codec also accepts filters such as `$share/x` that this
/// function refuses. See [`paho_mqtt_codec::topic`] for the underlying functions,
/// including `split_shared` for taking a shared subscription apart.
pub fn is_topic_filter_valid(filter: &str) -> bool {
    !filter.contains('\0')
        && paho_mqtt_codec::topic::validate_filter(filter, crate::MqttVersion::V5).is_ok()
}

/// A topic filter.
///
/// An MQTT topic filter is a multi-field string, delimited by forward
/// slashes, '/', in which fields can contain the wildcards:
///     '+' - Matches a single field
///     '#' - Matches all subsequent fields (must be last field in filter)
///
/// It's primary use is to match against incoming topics. The internal
/// implementation is optimized for that use case.
#[derive(Debug)]
pub enum TopicFilter {
    /// If there are no wildcards, the filter is a straight topic string.
    /// A match is a straight string comparison
    Topic(String),
    /// If there are wildcards, the filter is split by fields.
    Fields(Vec<String>),
}

impl TopicFilter {
    /// Creates a new topic filter from the string.
    /// This can fail if the filter is not correct, such as having a '#'
    /// wildcard in anyplace other than the last field, or if
    ///
    /// A shared subscription, `$share/{ShareName}/{filter}`, keeps the
    /// whole filter, so that it prints as it was given, and matches topics
    /// as its `{filter}` does; see [`matches`](Self::matches).
    pub fn new<S: Into<String>>(filter: S) -> Result<Self> {
        let filter = filter.into();

        if !is_topic_filter_valid(&filter) {
            return Err(Error::BadTopicFilter);
        }

        // If the topic contains any wildcards.
        let wild = filter.contains('+') || filter.contains('#');

        let v = if wild {
            let fields = filter.split('/').map(String::from).collect();
            Self::Fields(fields)
        } else {
            Self::Topic(filter)
        };

        Ok(v)
    }

    /// Creates a new topic filter from the string without checking it.
    pub fn new_unchecked<S: Into<String>>(filter: S) -> Self {
        let filter = filter.into();

        if filter.ends_with('#') || filter.contains('+') {
            Self::Fields(filter.split('/').map(String::from).collect())
        } else {
            Self::Topic(filter)
        }
    }

    /// Determines if the filter contains wildcards.
    #[inline]
    pub fn has_wildcards(&self) -> bool {
        matches!(self, Self::Fields(_))
    }

    /// Gets the number of fields in the topic filter.
    pub fn num_fields(&self) -> usize {
        match self {
            Self::Topic(filter) => filter.chars().filter(|&c| c == '/').count() + 1,
            Self::Fields(fields) => fields.len(),
        }
    }

    /// Determines if the topic matches the filter.
    ///
    /// This is the same as [`is_match`](Self::is_match), but uses a more
    /// consistent function name with other topic matchers.
    ///
    /// A shared subscription, `$share/{ShareName}/{filter}`, matches as its
    /// `{filter}` does, which is what an MQTT v5 server delivers to it. This
    /// is the v5 reading: v3.1 and v3.1.1 give `$share` no meaning, so a v3
    /// filter that happens to start with `$share/` is matched the v5 way too.
    pub fn matches(&self, topic: &str) -> bool {
        use crate::topic_matcher::{matching_part, topic_matches_iter};
        match self {
            Self::Topic(filter) => topic == matching_part(filter),
            Self::Fields(fields) => {
                // `$share`, the share name, then the filter proper: the
                // fields `split_shared` would take apart.
                let skip = if fields.len() > 2 && fields[0] == "$share" {
                    2
                } else {
                    0
                };
                topic_matches_iter(fields[skip..].iter().map(|s| s.as_str()), topic.split('/'))
            }
        }
    }

    /// Determines if the topic matches the filter.
    pub fn is_match(&self, topic: &str) -> bool {
        self.matches(topic)
    }
}

impl TryFrom<&str> for TopicFilter {
    type Error = Error;

    fn try_from(s: &str) -> Result<Self> {
        Self::new(s)
    }
}

impl TryFrom<String> for TopicFilter {
    type Error = Error;

    fn try_from(s: String) -> Result<Self> {
        Self::new(s)
    }
}

/// Parses a topic filter, so that `"a/+/c".parse::<TopicFilter>()` works as
/// [`TopicFilter::new`] does, failing on a filter that is not valid.
impl FromStr for TopicFilter {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::new(s)
    }
}

impl fmt::Display for TopicFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Topic(filter) => write!(f, "{}", filter),
            Self::Fields(fields) => write!(f, "{}", fields.join("/")),
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_topic_filter_from_str() {
        let filter: TopicFilter = "some/+/topic".parse().unwrap();
        assert!(filter.has_wildcards());
        assert!(filter.is_match("some/random/topic"));
        assert_eq!(filter.to_string(), "some/+/topic");

        // The same filter as the other conversions give.
        let filter = TopicFilter::try_from("some/+/topic").unwrap();
        assert_eq!(filter.to_string(), "some/+/topic");

        // An invalid filter is refused, as by `TopicFilter::new`.
        assert!("some/#/topic".parse::<TopicFilter>().is_err());
        assert!("some+/topic".parse::<TopicFilter>().is_err());
    }

    #[test]
    fn test_nonwild_topic_filter() {
        const FILTER0: &str = "test";

        let filter = TopicFilter::new(FILTER0).unwrap();
        assert!(matches!(filter, TopicFilter::Topic(ref s) if s == FILTER0));
        assert!(filter.is_match(FILTER0));
        assert!(!filter.has_wildcards());
        assert_eq!(filter.num_fields(), 1);
        assert_eq!(format!("{}", filter), FILTER0);

        const FILTER1: &str = "some/random/topic";

        let filter = TopicFilter::new(FILTER1).unwrap();
        assert!(matches!(filter, TopicFilter::Topic(ref s) if s == FILTER1));
        assert!(filter.is_match(FILTER1));
        assert!(!filter.has_wildcards());
        assert_eq!(filter.num_fields(), 3);
        assert_eq!(format!("{}", filter), FILTER1);
    }

    #[test]
    fn test_basic_topic_filter() {
        const FILTER0: &str = "#";

        let filter = TopicFilter::new(FILTER0).unwrap();
        assert!(matches!(filter, TopicFilter::Fields(_)));
        assert!(filter.is_match("this"));
        assert!(filter.is_match("this/that"));
        assert!(filter.is_match("some/topic/thing"));
        assert!(filter.has_wildcards());
        assert_eq!(filter.num_fields(), 1);
        assert_eq!(format!("{}", filter), FILTER0);

        const FILTER1: &str = "some/topic/#";

        let filter = TopicFilter::new(FILTER1).unwrap();
        assert!(matches!(filter, TopicFilter::Fields(_)));
        assert!(filter.is_match("some/topic/thing"));
        assert!(filter.is_match("some/topic"));
        assert!(filter.has_wildcards());
        assert_eq!(filter.num_fields(), 3);
        assert_eq!(format!("{}", filter), FILTER1);

        const FILTER2: &str = "some/+/thing";

        let filter = TopicFilter::new(FILTER2).unwrap();
        assert!(matches!(filter, TopicFilter::Fields(_)));
        assert!(filter.is_match("some/topic/thing"));
        assert!(!filter.is_match("some/topic/plus/thing"));
        assert!(filter.has_wildcards());
        assert_eq!(filter.num_fields(), 3);
        assert_eq!(format!("{}", filter), FILTER2);

        const FILTER3: &str = "some/+";

        let filter = TopicFilter::new(FILTER3).unwrap();
        assert!(matches!(filter, TopicFilter::Fields(_)));
        assert!(filter.is_match("some/thing"));
        assert!(!filter.is_match("some/thing/plus"));
        assert!(filter.has_wildcards());
        assert_eq!(filter.num_fields(), 2);
        assert_eq!(format!("{}", filter), FILTER3);
    }

    /// A shared subscription filter matches as the filter after its share
    /// name, which is what the server delivers to it.
    #[test]
    fn test_topic_filter_shared_subscription() {
        let f = TopicFilter::new("$share/group/a/+").unwrap();
        assert!(f.matches("a/x"));
        assert!(!f.matches("$share/group/a/x"));
        let f = TopicFilter::new("$share/group/a/b").unwrap();
        assert!(!f.has_wildcards());
        assert!(f.matches("a/b"));
        assert!(TopicFilter::new_unchecked("$share/g/#").matches("a/b"));
        assert!(TopicFilter::new("$share/group").is_err());

        // It keeps, and prints, the whole filter: what is subscribed to.
        for filter in ["$share/group/a/+", "$share/group/a/b", "$share/g/#"] {
            assert_eq!(TopicFilter::new(filter).unwrap().to_string(), filter);
            assert_eq!(TopicFilter::new_unchecked(filter).to_string(), filter);
        }
        assert_eq!(
            TopicFilter::new("$share/group/a/+").unwrap().num_fields(),
            4
        );
    }

    #[test]
    fn test_valid_topic_filters() {
        assert!(is_topic_filter_valid("foo/bar/baz"));
        assert!(is_topic_filter_valid("foo/+/baz"));
        assert!(is_topic_filter_valid("+/bar/#"));
        assert!(is_topic_filter_valid("#"));
        assert!(is_topic_filter_valid("+"));
        assert!(is_topic_filter_valid("foo/#"));
        assert!(is_topic_filter_valid("/"));
        assert!(is_topic_filter_valid("foo/bar/+"));
        assert!(is_topic_filter_valid("+/+/+"));

        // Shared subscriptions, which the filter rules also cover.
        assert!(is_topic_filter_valid("$share/group/foo/bar"));
        assert!(is_topic_filter_valid("$share/g/+/baz"));
        assert!(is_topic_filter_valid("$share/g/#"));
        assert!(TopicFilter::new("foo/bar/baz").is_ok());
        assert!(TopicFilter::new("foo/+/baz").is_ok());
        assert!(TopicFilter::new("+/bar/#").is_ok());
        assert!(TopicFilter::new("#").is_ok());
        assert!(TopicFilter::new("+").is_ok());
        assert!(TopicFilter::new("foo/#").is_ok());
        assert!(TopicFilter::new("/").is_ok());
        assert!(TopicFilter::new("foo/bar/+").is_ok());
        assert!(TopicFilter::new("+/+/+").is_ok());
    }

    #[test]
    fn test_invalid_topic_filters() {
        assert!(!is_topic_filter_valid(""));
        assert!(!is_topic_filter_valid("foo/bar#"));
        assert!(!is_topic_filter_valid("foo/bar/#/baz"));
        assert!(!is_topic_filter_valid("foo+"));
        assert!(!is_topic_filter_valid("foo/bar+baz"));
        assert!(!is_topic_filter_valid("foo/#/"));
        assert!(!is_topic_filter_valid("hello\0world"));

        assert!(TopicFilter::new("").is_err());
        assert!(TopicFilter::new("foo/bar#").is_err());
        assert!(TopicFilter::new("foo/bar/#/baz").is_err());
        assert!(TopicFilter::new("foo+").is_err());
        assert!(TopicFilter::new("foo/bar+baz").is_err());
        assert!(TopicFilter::new("foo/#/").is_err());
        assert!(TopicFilter::new("hello\0world").is_err());

        // Malformed shared subscriptions, which the hand-rolled check this
        // delegate replaced let through.
        assert!(!is_topic_filter_valid("$share/group"));
        assert!(!is_topic_filter_valid("$share//foo"));
        assert!(!is_topic_filter_valid("$share/gr+up/foo"));
        assert!(!is_topic_filter_valid("$share/g/"));
        assert!(!is_topic_filter_valid("$share/"));
    }

    #[test]
    fn test_topic_filter_matching() {
        // These should all match
        assert!(TopicFilter::new_unchecked("foo/bar").matches("foo/bar"));
        assert!(TopicFilter::new_unchecked("foo/+").matches("foo/bar"));
        assert!(TopicFilter::new_unchecked("foo/+/baz").matches("foo/bar/baz"));
        assert!(TopicFilter::new_unchecked("foo/+/#").matches("foo/bar/baz"));
        assert!(TopicFilter::new_unchecked("foo/bar/#").matches("foo/bar/baz"));
        assert!(TopicFilter::new_unchecked("foo/bar/#").matches("foo/bar"));
        assert!(TopicFilter::new_unchecked("A/B/+/#").matches("A/B/B/C"));
        assert!(TopicFilter::new_unchecked("#").matches("foo/bar/baz"));
        assert!(TopicFilter::new_unchecked("#").matches("/foo/bar"));
        assert!(TopicFilter::new_unchecked("/#").matches("/foo/bar"));
        assert!(TopicFilter::new_unchecked("$SYS/bar").matches("$SYS/bar"));
        assert!(TopicFilter::new_unchecked("foo/#").matches("foo/$bar"));
        assert!(TopicFilter::new_unchecked("foo/+/baz").matches("foo/$bar/baz"));
    }

    #[test]
    fn test_topic_filter_non_matching() {
        // None of these should match
        assert!(!TopicFilter::new_unchecked("test/6/#").matches("test/3"));
        assert!(!TopicFilter::new_unchecked("foo/bar").matches("foo"));
        assert!(!TopicFilter::new_unchecked("foo/+").matches("foo/bar/baz"));
        assert!(!TopicFilter::new_unchecked("foo/+/baz").matches("foo/bar/bar"));
        assert!(!TopicFilter::new_unchecked("foo/+/#").matches("fo2/bar/baz"));
        assert!(!TopicFilter::new_unchecked("/#").matches("foo/bar"));
        assert!(!TopicFilter::new_unchecked("#").matches("$SYS/bar"));
        assert!(!TopicFilter::new_unchecked("$BOB/bar").matches("$SYS/bar"));
        assert!(!TopicFilter::new_unchecked("+/bar").matches("$SYS/bar"));
    }
}
