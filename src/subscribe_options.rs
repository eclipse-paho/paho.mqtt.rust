// subscribe_options.rs
//
// The MQTT v5 options for a subscription.
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

/*******************************************************************************
 * Copyright (c) 2019-2022 Frank Pagliughi <fpagliughi@mindspring.com>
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

//! MQTT v5 subscribe options for the Paho MQTT Rust client library.
//! These are defined in section 3.8.3.1 of the MQTT v5 spec.
//! The defaults use the behavior that was present in MQTT v3.1.1.

use crate::{Error, Result};
use std::{convert::TryFrom, fmt};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// Wrapper type for No-Local Subscriptions
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoLocal(bool);

/// Receive our own publications when subscribed to the same topics.
/// This is the default and the same behavior as MQTT v3.x
pub const LOCAL: NoLocal = NoLocal(false);
/// Don't receive our own publications when subscribed to the same topics.
pub const NO_LOCAL: NoLocal = NoLocal(true);

/// Wrapper type for RetainAsPublish Subscriptions
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetainAsPublished(bool);

/// Retain flag is only set on publications sent by a broker if in
/// response to a subscribe request.
/// This is the default and the same behavior as MQTT v3.x
pub const NO_RETAIN_AS_PUBLISHED: RetainAsPublished = RetainAsPublished(false);
/// Keep the retain flag as on the original publish message
pub const RETAIN_AS_PUBLISHED: RetainAsPublished = RetainAsPublished(true);

/// The options for subscription retain handling.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[repr(u8)]
pub enum RetainHandling {
    /// Send retained messages at the time of the subscribe
    /// This is the default and the same behavior as MQTT v3.x
    #[default]
    SendRetainedOnSubscribe = 0,
    /// Send retained messages on subscribe only if subscription is new
    SendRetainedOnNew = 1,
    /// Do not send retained messages at all
    DontSendRetained = 2,
}

impl fmt::Display for RetainHandling {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use RetainHandling::*;
        match *self {
            SendRetainedOnSubscribe => write!(f, "Send Retain on Subscribe"),
            SendRetainedOnNew => write!(f, "Send Retain on New"),
            DontSendRetained => write!(f, "Don't Send Retain"),
        }
    }
}

impl TryFrom<u8> for RetainHandling {
    type Error = Error;

    fn try_from(val: u8) -> Result<Self> {
        use RetainHandling::*;
        match val {
            0 => Ok(SendRetainedOnSubscribe),
            1 => Ok(SendRetainedOnNew),
            2 => Ok(DontSendRetained),
            _ => Err(Error::InvalidArgument(format!(
                "invalid value for RetainHandling: {val}"
            ))),
        }
    }
}

/////////////////////////////////////////////////////////////////////////////

/// The MQTT v5 subscribe options, set for each topic filter of a
/// subscription (§3.8.3.1).
///
/// Defaults for each of these keep the original v3 behavior. They are MQTT
/// v5 only: on a v3 connection a subscribe with any of them changed from
/// its default fails with [`Error::WrongMqttVersion`].
///
/// The type is `#[non_exhaustive]`, so that a field can be added without a
/// breaking change: outside this crate, start from the builder or
/// [`Default`] and set the public fields, rather than writing a struct
/// literal.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SubscribeOptions {
    /// Whether the client should receive its own published messages.
    /// Set to `true` to prevent this from happening.
    pub no_local: bool,
    /// Whether to keep the retain flag as it was on the original published message.
    pub retain_as_published: bool,
    /// The retain handling.
    /// See `RetainHandling`.
    pub retain_handling: RetainHandling,
}

impl SubscribeOptions {
    /// Creates set of subscribe options.
    pub fn new<H>(no_local: bool, retain_as_published: bool, retain_handling: H) -> Self
    where
        H: Into<Option<RetainHandling>>,
    {
        SubscribeOptions {
            no_local,
            retain_as_published,
            retain_handling: retain_handling.into().unwrap_or_default(),
        }
    }

    /// Creates set of subscribe options with NO_LOCAL set.
    pub fn with_no_local() -> Self {
        SubscribeOptions {
            no_local: true,
            ..SubscribeOptions::default()
        }
    }

    /// Creates set of subscribe options with RETAIN_AS_PUBLISHED set.
    pub fn with_retain_as_published() -> Self {
        SubscribeOptions {
            retain_as_published: true,
            ..SubscribeOptions::default()
        }
    }

    /// Creates set of subscribe options with retain handling set.
    pub fn with_retain_handling(retain_handling: RetainHandling) -> Self {
        SubscribeOptions {
            retain_handling,
            ..SubscribeOptions::default()
        }
    }

    /// Gets whether the client asks not to be sent its own publications.
    ///
    /// The fields of this struct are public, so new code can simply read
    /// [`no_local`](Self::no_local). The accessors are kept for
    /// compatibility with the v1.x API.
    pub fn no_local(&self) -> bool {
        self.no_local
    }

    /// Gets whether the retain flag is kept as the publisher set it.
    pub fn retain_as_published(&self) -> bool {
        self.retain_as_published
    }

    /// Gets when retained messages are sent for a new subscription.
    pub fn retain_handling(&self) -> RetainHandling {
        self.retain_handling
    }
}

// Shorthands for the options, in field order, for the calls that take
// `T: Into<SubscribeOptions>` (`subscribe_with_options` and the `Topic`
// subscribe helpers): `true` asks for no-local, `(true, true)` adds
// retain-as-published, and a third element sets the retain handling.
// Carried over unchanged from v1.x, so code passing them still compiles.

impl From<NoLocal> for SubscribeOptions {
    fn from(no_local: NoLocal) -> Self {
        SubscribeOptions::new(no_local.0, false, None)
    }
}

impl From<Option<NoLocal>> for SubscribeOptions {
    fn from(no_local: Option<NoLocal>) -> Self {
        SubscribeOptions::new(no_local.unwrap_or_default().0, false, None)
    }
}

impl From<RetainAsPublished> for SubscribeOptions {
    fn from(rap: RetainAsPublished) -> Self {
        SubscribeOptions::new(false, rap.0, None)
    }
}

impl From<Option<RetainAsPublished>> for SubscribeOptions {
    fn from(rap: Option<RetainAsPublished>) -> Self {
        SubscribeOptions::new(false, rap.unwrap_or_default().0, None)
    }
}

impl From<RetainHandling> for SubscribeOptions {
    fn from(retain_handling: RetainHandling) -> Self {
        SubscribeOptions::new(false, false, retain_handling)
    }
}

impl From<Option<RetainHandling>> for SubscribeOptions {
    fn from(retain_handling: Option<RetainHandling>) -> Self {
        SubscribeOptions::new(false, false, retain_handling.unwrap_or_default())
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Builder
/////////////////////////////////////////////////////////////////////////////

/// Builder for creating subscription options.
///
/// A chain of its setters can be passed straight to the calls that take
/// `Into<SubscribeOptions>`, without [`finalize`](Self::finalize):
///
/// ```
/// # use paho_mqtt as mqtt;
/// # #[cfg(any(feature = "tokio", feature = "smol"))]
/// # fn f(cli: &mqtt::AsyncClient) {
/// cli.subscribe_with_options(
///     "chat/group",
///     1,
///     mqtt::SubscribeOptionsBuilder::new().no_local(true),
///     None,
/// );
/// # }
/// ```
#[derive(Debug, Default, Clone, Copy)]
pub struct SubscribeOptionsBuilder(SubscribeOptions);

impl SubscribeOptionsBuilder {
    /// Create a new `SubscribeOptionsBuilder`
    pub fn new() -> Self {
        SubscribeOptionsBuilder::default()
    }

    /// Set so that the server doesn't send the client the messages it
    /// publishes itself on a topic matching the filter: the v5 No Local
    /// option.
    ///
    /// The default, `false`, is the v3 behavior, in which a client gets its
    /// own messages back. It is MQTT v5 only: `true` on a v3 connection
    /// fails the subscribe with [`Error::WrongMqttVersion`]. It must be
    /// `false` for a shared subscription (MQTT-3.8.3-4).
    pub fn no_local(&mut self, on: bool) -> &mut Self {
        self.0.no_local = on;
        self
    }

    /// Set to keep the retain flag as on the original published message:
    /// the v5 Retain As Published option.
    ///
    /// If not set, the original MQTT behavior, the server sets the retain
    /// flag only on retained messages it sends because of a new
    /// subscription, and clears it on messages forwarded as they are
    /// published. It is MQTT v5 only: `true` on a v3 connection fails the
    /// subscribe with [`Error::WrongMqttVersion`].
    pub fn retain_as_published(&mut self, retain: bool) -> &mut Self {
        self.0.retain_as_published = retain;
        self
    }

    /// Sets whether the server sends the retained messages matching the
    /// filter when the subscription is made: the v5 Retain Handling option.
    ///
    /// - [`SendRetainedOnSubscribe`](RetainHandling::SendRetainedOnSubscribe),
    ///   the default and the v3 behavior: send them on every subscribe.
    /// - [`SendRetainedOnNew`](RetainHandling::SendRetainedOnNew): send them
    ///   only if the subscription did not already exist, so a client that
    ///   repeats a subscribe on reconnecting gets them only once.
    /// - [`DontSendRetained`](RetainHandling::DontSendRetained): never send
    ///   them.
    ///
    /// It is MQTT v5 only: anything but the default on a v3 connection
    /// fails the subscribe with [`Error::WrongMqttVersion`].
    pub fn retain_handling(&mut self, handling: RetainHandling) -> &mut Self {
        self.0.retain_handling = handling;
        self
    }

    /// Finalizes the builder to create the subscribe options.
    pub fn finalize(&self) -> SubscribeOptions {
        self.0
    }
}

/// Takes the options a builder holds, the same as
/// [`SubscribeOptionsBuilder::finalize`].
impl From<SubscribeOptionsBuilder> for SubscribeOptions {
    fn from(builder: SubscribeOptionsBuilder) -> Self {
        builder.0
    }
}

/// Copies out the options a builder holds, the same as
/// [`SubscribeOptionsBuilder::finalize`].
///
/// The builder's setters return `&mut SubscribeOptionsBuilder`, so this is
/// the conversion a chain of them reaches, and lets the chain stand in for
/// the options that `subscribe_with_options` and the `Topic` subscribe
/// helpers take.
impl From<&mut SubscribeOptionsBuilder> for SubscribeOptions {
    fn from(builder: &mut SubscribeOptionsBuilder) -> Self {
        builder.0
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retain_handling_from_int() {
        assert_eq!(
            RetainHandling::try_from(2).unwrap(),
            RetainHandling::DontSendRetained
        );
        assert!(matches!(
            RetainHandling::try_from(3),
            Err(Error::InvalidArgument(msg)) if msg.contains('3')
        ));
    }

    #[test]
    fn test_with() {
        let opts = SubscribeOptions::with_no_local();

        assert!(opts.no_local);
        assert!(!opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());

        let opts = SubscribeOptions::with_retain_as_published();

        assert!(!opts.no_local);
        assert!(opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());

        let opts = SubscribeOptions::with_retain_handling(RetainHandling::SendRetainedOnNew);

        assert!(!opts.no_local);
        assert!(!opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::SendRetainedOnNew);
    }

    #[test]
    fn test_from_tuple_one() {
        let opts = SubscribeOptions::from(true);

        assert!(opts.no_local);
        assert!(!opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());
    }

    #[test]
    fn test_from_tuple_two() {
        let opts = SubscribeOptions::from((true, true));

        assert!(opts.no_local);
        assert!(opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());
    }

    #[test]
    fn test_from_tuple_three() {
        let opts = SubscribeOptions::from((true, true, RetainHandling::SendRetainedOnNew));

        assert!(opts.no_local);
        assert!(opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::SendRetainedOnNew);
    }

    #[test]
    fn test_builder_default() {
        let opts = SubscribeOptionsBuilder::new().finalize();

        assert!(!opts.no_local);
        assert!(!opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());
    }

    #[test]
    fn test_builder_no_local() {
        let opts = SubscribeOptionsBuilder::new().no_local(true).finalize();

        assert!(opts.no_local);
        assert!(!opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());
    }

    #[test]
    fn test_builder_retain_as_published() {
        let opts = SubscribeOptionsBuilder::new()
            .retain_as_published(true)
            .finalize();

        assert!(!opts.no_local);
        assert!(opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::default());
    }

    #[test]
    fn test_builder_retain_handling() {
        let opts = SubscribeOptionsBuilder::new()
            .retain_handling(RetainHandling::DontSendRetained)
            .finalize();

        assert!(!opts.no_local);
        assert!(!opts.retain_as_published);
        assert_eq!(opts.retain_handling, RetainHandling::DontSendRetained);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_serde_round_trip() {
        let opts = SubscribeOptions::new(true, true, RetainHandling::DontSendRetained);
        let back: SubscribeOptions =
            serde_json::from_str(&serde_json::to_string(&opts).unwrap()).unwrap();
        assert!(back.no_local);
        assert!(back.retain_as_published);
        assert_eq!(back.retain_handling, RetainHandling::DontSendRetained);

        let empty: SubscribeOptions = serde_json::from_str("{}").unwrap();
        assert!(!empty.no_local);
    }

    // The accessors removed when the fields became public.
    #[test]
    fn test_accessors() {
        let opts = SubscribeOptionsBuilder::new()
            .no_local(true)
            .retain_as_published(true)
            .retain_handling(RetainHandling::DontSendRetained)
            .finalize();
        assert!(opts.no_local());
        assert!(opts.retain_as_published());
        assert_eq!(RetainHandling::DontSendRetained, opts.retain_handling());

        let opts = SubscribeOptions::default();
        assert!(!opts.no_local());
        assert!(!opts.retain_as_published());
        assert_eq!(RetainHandling::default(), opts.retain_handling());
    }

    #[test]
    fn test_from_builder() {
        fn take<T: Into<SubscribeOptions>>(opts: T) -> SubscribeOptions {
            opts.into()
        }
        let expected = SubscribeOptions::new(true, false, RetainHandling::SendRetainedOnNew);

        // A chain of setters, by `&mut`.
        let opts = take(
            SubscribeOptionsBuilder::new()
                .no_local(true)
                .retain_handling(RetainHandling::SendRetainedOnNew),
        );
        assert_eq!(opts, expected);

        // By value.
        let mut b = SubscribeOptionsBuilder::new();
        b.no_local(true)
            .retain_handling(RetainHandling::SendRetainedOnNew);
        assert_eq!(take(b), expected);
        assert_eq!(b.finalize(), expected);
        assert_ne!(take(b), SubscribeOptions::default());
    }
}
