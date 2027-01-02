// paho-mqtt-codec/src/subscribe.rs
//
// This file is part of the Eclipse Paho MQTT Rust Codec library.

/*******************************************************************************
 * Copyright (c) 2026 Frank Pagliughi <fpagliughi@mindspring.com>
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

//! MQTT SUBSCRIBE and SUBACK packets.
//!
//! SUBSCRIBE carries per-subscription options in a single byte. In v3
//! that byte is just the requested QoS; in v5 it also carries `no_local`,
//! `retain_as_published`, and `retain_handling` flags. The unified
//! [`Subscription`] struct carries all fields; v3 decode leaves the v5
//! fields at their defaults, and v3 encode refuses a subscription that sets
//! any of them rather than drop it silently.

use crate::{
    Error, MqttVersion, PacketType, Properties, QoS, ReasonCode, Result, String, Vec, topic,
    wire::{check_packet_id, get_utf8, put_utf8, utf8_wire_size},
};
use bytes::{Buf, BufMut, Bytes};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/////////////////////////////////////////////////////////////////////////////

/// How the broker should send retained messages when a subscription is created.
///
/// Carried in the [`Subscription`] options byte (v5 only, bits 5–4).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[repr(u8)]
pub enum RetainHandling {
    /// Send retained messages at subscribe time (v3 behaviour).
    #[default]
    SendOnSubscribe = 0,
    /// Send retained messages only if the subscription does not already exist.
    SendIfNew = 1,
    /// Do not send retained messages at subscribe time.
    DoNotSend = 2,
}

impl TryFrom<u8> for RetainHandling {
    type Error = Error;

    /// Converts the two-bit option value into a retain handling.
    ///
    /// Returns [`Error::ProtocolError`] for 3, which the specification
    /// reserves (§3.8.3.1), and for anything that doesn't fit in two bits.
    fn try_from(val: u8) -> Result<Self> {
        match val {
            0 => Ok(Self::SendOnSubscribe),
            1 => Ok(Self::SendIfNew),
            2 => Ok(Self::DoNotSend),
            _ => Err(Error::ProtocolError),
        }
    }
}

/////////////////////////////////////////////////////////////////////////////

/// A single topic-filter entry inside a SUBSCRIBE packet.
///
/// On v3 connections the v5-only fields (`no_local`,
/// `retain_as_published`, `retain_handling`) must be left at their
/// defaults: encode returns [`Error::ProtocolError`] otherwise, rather than
/// drop an option the caller asked for. Decode leaves them at their
/// defaults.
///
/// On v5, `no_local` may not be set on a shared subscription
/// (`$share/...`, [MQTT-3.8.3-4]); encode and decode both return
/// [`Error::ProtocolError`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct Subscription {
    /// Topic filter, may contain `+` and `#` wildcards.
    pub topic_filter: String,
    /// Maximum QoS the client is willing to accept for this subscription.
    pub qos: QoS,
    /// v5: do not deliver messages published by this client to itself.
    pub no_local: bool,
    /// v5: forward the RETAIN flag as received rather than clearing it.
    pub retain_as_published: bool,
    /// v5: how retained messages are sent on subscribe.
    pub retain_handling: RetainHandling,
}

impl Subscription {
    /// Creates a subscription with v5 fields set to their defaults.
    pub fn new(topic_filter: impl Into<String>, qos: QoS) -> Self {
        Self {
            topic_filter: topic_filter.into(),
            qos,
            no_local: false,
            retain_as_published: false,
            retain_handling: RetainHandling::default(),
        }
    }

    /// Checks the options against the version, `ver`: no v5-only option on
    /// v3, and no No Local on a v5 shared subscription.
    fn check_options(&self, ver: MqttVersion) -> Result<()> {
        let ok = if ver == MqttVersion::V5 {
            !(self.no_local && topic::split_shared(&self.topic_filter).is_some())
        } else {
            !self.no_local
                && !self.retain_as_published
                && self.retain_handling == RetainHandling::SendOnSubscribe
        };
        if ok {
            Ok(())
        } else {
            Err(Error::ProtocolError)
        }
    }

    /// Returns the encoded options byte for the given version, `ver`.
    fn options_byte(&self, ver: MqttVersion) -> u8 {
        let mut byte = self.qos as u8;
        if ver == MqttVersion::V5 {
            if self.no_local {
                byte |= 0x04;
            }
            if self.retain_as_published {
                byte |= 0x08;
            }
            byte |= (self.retain_handling as u8) << 4;
        }
        byte
    }
}

/////////////////////////////////////////////////////////////////////////////

/// A SUBSCRIBE packet, unified across MQTT v3.1, v3.1.1, and v5.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct Subscribe {
    /// Packet identifier.
    pub packet_id: u16,
    /// One or more topic-filter / options pairs. Must not be empty.
    pub subscriptions: Vec<Subscription>,
    /// MQTT v5 properties; empty on v3 connections.
    pub properties: Properties,
}

impl Subscribe {
    /// Creates a SUBSCRIBE with no properties, valid on any version.
    pub fn new(packet_id: u16, subscriptions: Vec<Subscription>) -> Self {
        Self {
            packet_id,
            subscriptions,
            properties: Properties::new(),
        }
    }

    /// Creates a SUBSCRIBE carrying MQTT v5 properties.
    ///
    /// v5 only.
    ///
    /// Only `SubscriptionIdentifier` and `UserProperty` are permitted here
    /// (§3.8.2.1), and the identifier at most once — unlike in a PUBLISH,
    /// where the server may send several. [`encode`](Self::encode) rejects
    /// anything else. A v3 connection cannot carry properties at all.
    pub fn with_properties(
        packet_id: u16,
        subscriptions: Vec<Subscription>,
        properties: Properties,
    ) -> Self {
        Self {
            packet_id,
            subscriptions,
            properties,
        }
    }

    /// Returns the remaining-length byte count for version, `ver`.
    pub fn encoded_size(&self, ver: MqttVersion) -> usize {
        let mut size = 2; // packet_id
        size += self.properties.encoded_size(ver);
        for sub in &self.subscriptions {
            size += utf8_wire_size(&sub.topic_filter) + 1; // filter + options byte
        }
        size
    }

    /// Encodes the variable header and payload into `dst`.
    ///
    /// Returns [`Error::ProtocolError`] if `packet_id` is 0 or
    /// `subscriptions` is empty (MQTT-3.8.3-2) — the same rules decode
    /// applies.
    ///
    /// On error `dst` may hold part of the packet; see
    /// [encoding errors](crate#encoding-errors).
    pub fn encode<B: BufMut>(&self, dst: &mut B, ver: MqttVersion) -> Result<()> {
        if self.subscriptions.is_empty() {
            return Err(Error::ProtocolError);
        }
        dst.put_u16(check_packet_id(self.packet_id)?);
        self.properties.check_context(PacketType::Subscribe)?;
        self.properties.encode(dst, ver)?;
        for sub in &self.subscriptions {
            topic::validate_filter(&sub.topic_filter, ver)?;
            sub.check_options(ver)?;
            put_utf8(&sub.topic_filter, dst)?;
            dst.put_u8(sub.options_byte(ver));
        }
        Ok(())
    }

    /// Decodes from the raw `payload` bytes for the given version, `ver`.
    pub fn decode(mut payload: Bytes, ver: MqttVersion) -> Result<Self> {
        if payload.remaining() < 2 {
            return Err(Error::PacketTooShort);
        }
        let packet_id = check_packet_id(payload.get_u16())?;
        let properties = Properties::decode_in(&mut payload, ver, PacketType::Subscribe)?;
        let mut subscriptions = Vec::new();
        while payload.has_remaining() {
            let topic_filter = get_utf8(&mut payload)?;
            topic::validate_filter(&topic_filter, ver)?;
            if !payload.has_remaining() {
                return Err(Error::PacketTooShort);
            }
            let options = payload.get_u8();
            // QoS 3 is Malformed in v3.1.1 (§3.8.3.1) but a Protocol Error
            // in v5 (§3.8.3.1).
            let qos = QoS::try_from(options & 0x03).map_err(|e| match ver {
                MqttVersion::V5 => Error::ProtocolError,
                _ => e,
            })?;

            let (no_local, retain_as_published, retain_handling) = match ver {
                MqttVersion::V5 => {
                    if options & 0xC0 != 0 {
                        return Err(Error::MalformedPacket); // reserved bits must be 0
                    }
                    // Retain handling 3 is a Protocol Error (§3.8.3.1).
                    let rh = RetainHandling::try_from((options >> 4) & 0x03)?;
                    (options & 0x04 != 0, options & 0x08 != 0, rh)
                }
                _ => {
                    if options & 0xFC != 0 {
                        return Err(Error::MalformedPacket); // bits 7-2 reserved in v3
                    }
                    (false, false, RetainHandling::SendOnSubscribe)
                }
            };

            let sub = Subscription {
                topic_filter,
                qos,
                no_local,
                retain_as_published,
                retain_handling,
            };
            sub.check_options(ver)?;
            subscriptions.push(sub);
        }

        if subscriptions.is_empty() {
            return Err(Error::ProtocolError); // SUBSCRIBE must have ≥1 filter (MQTT-3.8.3-2)
        }

        Ok(Self {
            packet_id,
            subscriptions,
            properties,
        })
    }
}

/////////////////////////////////////////////////////////////////////////////

/// A SUBACK packet, unified across MQTT v3.1, v3.1.1, and v5.
///
/// In v3 the per-subscription return codes:
/// - `0x00` - `0x02` = Max QoS Granted
/// - `0x80` = Failure
///
/// These share byte values with
/// [`ReasonCode::GrantedQos0`] / `GrantedQos1` / `GrantedQos2` /
/// [`ReasonCode::UnspecifiedError`], so no translation is needed. Any other
/// code is rejected on a v3 connection in both directions.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct SubAck {
    /// Packet identifier matching the original SUBSCRIBE.
    pub packet_id: u16,
    /// One reason code per topic filter in the SUBSCRIBE, in order.
    pub reason_codes: Vec<ReasonCode>,
    /// MQTT v5 properties; empty on v3 connections.
    pub properties: Properties,
}

impl SubAck {
    /// Creates a SUBACK with no properties, valid on any version.
    ///
    /// For v3, the [`ReasonCode`] values are the same as the return codes,
    /// where `0-2` is the maximum QoS granted for each subscription request,
    /// or `0x80` indicates a failure.
    pub fn new(packet_id: u16, reason_codes: Vec<ReasonCode>) -> Self {
        Self {
            packet_id,
            reason_codes,
            properties: Properties::new(),
        }
    }

    /// Creates a SUBACK carrying MQTT v5 properties.
    ///
    /// v5 only.
    ///
    /// Only `ReasonString` and `UserProperty` are permitted here (§3.9.2.1);
    /// [`encode`](Self::encode) rejects anything else. A v3 connection
    /// cannot carry properties at all, and its reason codes are limited to
    /// the four v3 return codes.
    pub fn with_properties(
        packet_id: u16,
        reason_codes: Vec<ReasonCode>,
        properties: Properties,
    ) -> Self {
        Self {
            packet_id,
            reason_codes,
            properties,
        }
    }

    /// Returns the remaining-length byte count for version, `ver`.
    pub fn encoded_size(&self, ver: MqttVersion) -> usize {
        2 + self.properties.encoded_size(ver) + self.reason_codes.len()
    }

    /// Encodes the variable header and payload into `dst`.
    ///
    /// Returns [`Error::ProtocolError`] if `packet_id` is 0 or
    /// `reason_codes` is empty (MQTT-3.9.3-1), and
    /// [`Error::MalformedPacket`] if `ver` is v3 and a code is not one of the
    /// four v3 return codes (see [`is_v3_return_code`](Self::is_v3_return_code)).
    /// A code a SUBACK may not carry at all (§3.9.3; see
    /// [`ReasonCode::is_allowed_in`]) is [`Error::ProtocolError`] on either
    /// version.
    ///
    /// On error `dst` may hold part of the packet; see
    /// [encoding errors](crate#encoding-errors).
    pub fn encode<B: BufMut>(&self, dst: &mut B, ver: MqttVersion) -> Result<()> {
        if self.reason_codes.is_empty() {
            return Err(Error::ProtocolError);
        }
        for &rc in &self.reason_codes {
            rc.check_allowed_in(PacketType::SubAck)?;
        }
        dst.put_u16(check_packet_id(self.packet_id)?);
        self.properties.check_context(PacketType::SubAck)?;
        self.properties.encode(dst, ver)?;
        for &rc in &self.reason_codes {
            if !ver.is_v5() && !Self::is_v3_return_code(rc) {
                return Err(Error::MalformedPacket);
            }
            dst.put_u8(rc as u8);
        }
        Ok(())
    }

    /// Returns `true` for the four return codes a v3 SUBACK may carry:
    /// `GrantedQos0`/`1`/`2` (0x00–0x02) and `UnspecifiedError` (0x80, the
    /// v3 "Failure"). Every other value is reserved in v3 (§3.9.3).
    pub fn is_v3_return_code(rc: ReasonCode) -> bool {
        matches!(
            rc,
            ReasonCode::GrantedQos0
                | ReasonCode::GrantedQos1
                | ReasonCode::GrantedQos2
                | ReasonCode::UnspecifiedError
        )
    }

    /// Decodes from the raw `payload` bytes for the given version, `ver`.
    ///
    /// On v3, a return code other than the four of
    /// [`is_v3_return_code`](Self::is_v3_return_code) is
    /// [`Error::MalformedPacket`], a reserved value; on v5, a reason code the
    /// specification does not define, or one a SUBACK may not carry (§3.9.3),
    /// is [`Error::ProtocolError`].
    pub fn decode(mut payload: Bytes, ver: MqttVersion) -> Result<Self> {
        if payload.remaining() < 2 {
            return Err(Error::PacketTooShort);
        }
        let packet_id = check_packet_id(payload.get_u16())?;
        let properties = Properties::decode_in(&mut payload, ver, PacketType::SubAck)?;
        let reason_codes = payload
            .iter()
            .copied()
            .map(|b| {
                if ver.is_v5() {
                    return ReasonCode::try_from(b);
                }
                // v3 defines only 0x00–0x02 and 0x80; every other byte is
                // reserved there and Malformed, whether or not v5 gives it
                // a meaning, as for a CONNACK return code.
                ReasonCode::try_from(b)
                    .ok()
                    .filter(|&rc| Self::is_v3_return_code(rc))
                    .ok_or(Error::MalformedPacket)
            })
            .collect::<Result<Vec<_>>>()?;
        if reason_codes.is_empty() {
            return Err(Error::ProtocolError); // one code per filter (MQTT-3.9.3-1)
        }
        for &rc in &reason_codes {
            rc.check_allowed_in(PacketType::SubAck)?;
        }
        Ok(Self {
            packet_id,
            reason_codes,
            properties,
        })
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Property, PropertyId};
    use alloc::vec;
    use bytes::BytesMut;

    #[test]
    fn test_retain_handling_try_from_u8() {
        assert_eq!(
            RetainHandling::try_from(0),
            Ok(RetainHandling::SendOnSubscribe)
        );
        assert_eq!(RetainHandling::try_from(1), Ok(RetainHandling::SendIfNew));
        assert_eq!(RetainHandling::try_from(2), Ok(RetainHandling::DoNotSend));
        for bad in [3_u8, 4, 255] {
            assert_eq!(
                RetainHandling::try_from(bad),
                Err(Error::ProtocolError),
                "{bad}"
            );
        }
    }

    fn v311() -> MqttVersion {
        MqttVersion::V3_1_1
    }

    fn v5() -> MqttVersion {
        MqttVersion::V5
    }

    fn sub(filter: &str, qos: QoS) -> Subscription {
        Subscription::new(filter, qos)
    }

    // ======================================================================
    // Subscribe
    // ======================================================================

    fn round_trip_subscribe(s: Subscribe, ver: MqttVersion) {
        let mut dst = BytesMut::new();
        s.encode(&mut dst, ver).unwrap();
        let decoded = Subscribe::decode(dst.freeze(), ver).unwrap();
        assert_eq!(decoded, s);
    }

    // ---- basic encode ----

    #[test]
    fn test_subscribe_encode_single_v311() {
        let s = Subscribe::new(1, vec![sub("a/b", QoS::AtLeastOnce)]);
        let mut dst = BytesMut::new();
        s.encode(&mut dst, v311()).unwrap();
        // packet_id=1, topic len=3, "a/b", qos=1
        assert_eq!(&dst[..], &[0x00, 0x01, 0x00, 0x03, b'a', b'/', b'b', 0x01]);
    }

    #[test]
    fn test_subscribe_encode_v5_has_properties_byte() {
        let s = Subscribe::new(1, vec![sub("t", QoS::AtMostOnce)]);
        let mut dst = BytesMut::new();
        s.encode(&mut dst, v5()).unwrap();
        // After packet_id, byte 2 should be the properties VBI (0x00)
        assert_eq!(dst[2], 0x00);
    }

    // ---- round-trip ----

    #[test]
    fn test_subscribe_round_trip_single_v311() {
        round_trip_subscribe(
            Subscribe::new(5, vec![sub("sensors/#", QoS::AtMostOnce)]),
            v311(),
        );
    }

    #[test]
    fn test_subscribe_round_trip_multi_v311() {
        round_trip_subscribe(
            Subscribe::new(
                10,
                vec![
                    sub("a/b", QoS::AtMostOnce),
                    sub("c/+/d", QoS::AtLeastOnce),
                    sub("#", QoS::ExactlyOnce),
                ],
            ),
            v311(),
        );
    }

    #[test]
    fn test_subscribe_round_trip_single_v5() {
        round_trip_subscribe(Subscribe::new(1, vec![sub("t/u", QoS::AtLeastOnce)]), v5());
    }

    // ---- v5 subscription options ----

    #[test]
    fn test_subscribe_v5_options_round_trip() {
        let sub_full = Subscription {
            topic_filter: "t".into(),
            qos: QoS::AtLeastOnce,
            no_local: true,
            retain_as_published: true,
            retain_handling: RetainHandling::SendIfNew,
        };
        round_trip_subscribe(Subscribe::new(3, vec![sub_full]), v5());
    }

    #[test]
    fn test_subscribe_v5_no_local_encoded() {
        let sub_nl = Subscription {
            topic_filter: "t".into(),
            qos: QoS::AtMostOnce,
            no_local: true,
            retain_as_published: false,
            retain_handling: RetainHandling::SendOnSubscribe,
        };
        // options byte = QoS(0) | no_local(0x04) = 0x04
        assert_eq!(sub_nl.options_byte(v5()), 0x04);
    }

    #[test]
    fn test_subscribe_v5_retain_handling_encoded() {
        let sub_rh = Subscription {
            topic_filter: "t".into(),
            qos: QoS::AtMostOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: RetainHandling::DoNotSend,
        };
        // retain_handling=2 → bits 5-4 = 10 → 0x20
        assert_eq!(sub_rh.options_byte(v5()), 0x20);
    }

    // A v5-only option set on a v3 subscription is refused, not dropped
    // (a v5-only field on v3 is a Protocol Error).
    #[test]
    fn test_subscribe_v5_options_on_v3_are_an_error() {
        let mut no_local = sub("t", QoS::AtLeastOnce);
        no_local.no_local = true;
        let mut rap = sub("t", QoS::AtLeastOnce);
        rap.retain_as_published = true;
        let mut rh = sub("t", QoS::AtLeastOnce);
        rh.retain_handling = RetainHandling::DoNotSend;

        for s in [no_local, rap, rh] {
            for ver in [MqttVersion::V3_1, v311()] {
                let mut dst = BytesMut::new();
                assert_eq!(
                    Subscribe::new(1, vec![s.clone()]).encode(&mut dst, ver),
                    Err(Error::ProtocolError),
                    "{s:?} {ver:?}"
                );
            }
            round_trip_subscribe(Subscribe::new(1, vec![s]), v5());
        }
        // The defaults are fine, and only the QoS is written.
        assert_eq!(sub("t", QoS::AtLeastOnce).options_byte(v311()), 0x01);
    }

    // No Local on a shared subscription is a Protocol Error
    // ([MQTT-3.8.3-4]).
    #[test]
    fn test_subscribe_no_local_on_shared_is_protocol_error() {
        let mut s = sub("$share/g/a/b", QoS::AtLeastOnce);
        s.no_local = true;
        let mut dst = BytesMut::new();
        assert_eq!(
            Subscribe::new(1, vec![s]).encode(&mut dst, v5()),
            Err(Error::ProtocolError)
        );

        // Decode: build it without No Local, then set the bit.
        let s = Subscribe::new(1, vec![sub("$share/g/a/b", QoS::AtLeastOnce)]);
        let mut dst = BytesMut::new();
        s.encode(&mut dst, v5()).unwrap();
        let last = dst.len() - 1;
        dst[last] |= 0x04;
        assert_eq!(
            Subscribe::decode(dst.freeze(), v5()),
            Err(Error::ProtocolError)
        );

        // Not shared: fine.
        let mut s = sub("a/b", QoS::AtLeastOnce);
        s.no_local = true;
        round_trip_subscribe(Subscribe::new(1, vec![s]), v5());
    }

    // A subscription QoS of 3 is Malformed in v3.1.1 but a Protocol Error in
    // v5 (§3.8.3.1).
    #[test]
    fn test_subscribe_qos_3_classification_by_version() {
        let s = Subscribe::new(1, vec![sub("t", QoS::AtMostOnce)]);
        for (ver, err) in [(v311(), Error::BadQoS), (v5(), Error::ProtocolError)] {
            let mut dst = BytesMut::new();
            s.encode(&mut dst, ver).unwrap();
            let last = dst.len() - 1;
            dst[last] |= 0x03;
            let got = Subscribe::decode(dst.freeze(), ver);
            assert_eq!(got, Err(err), "{ver:?}");
        }
    }

    // ---- encoded_size ----

    #[test]
    fn test_subscribe_encoded_size_v311() {
        let s = Subscribe::new(1, vec![sub("abc", QoS::AtMostOnce)]);
        // 2 (id) + (2+3) (filter) + 1 (qos) = 8
        assert_eq!(s.encoded_size(v311()), 8);
    }

    #[test]
    fn test_subscribe_encoded_size_v5() {
        let s = Subscribe::new(1, vec![sub("abc", QoS::AtMostOnce)]);
        // 2 (id) + 1 (props VBI) + (2+3) + 1 = 9
        assert_eq!(s.encoded_size(v5()), 9);
    }

    #[test]
    fn test_subscribe_encoded_size_matches_encode() {
        let s = Subscribe::new(
            7,
            vec![sub("a/b", QoS::AtMostOnce), sub("c/#", QoS::ExactlyOnce)],
        );
        for ver in [v311(), v5()] {
            let mut dst = BytesMut::new();
            s.encode(&mut dst, ver).unwrap();
            assert_eq!(dst.len(), s.encoded_size(ver));
        }
    }

    // ---- error cases ----

    #[test]
    fn test_subscribe_decode_empty_subscriptions_errors() {
        // Only packet_id, no subscriptions
        let payload = Bytes::from_static(&[0x00, 0x01]);
        assert_eq!(
            Subscribe::decode(payload, v311()),
            Err(Error::ProtocolError)
        );
    }

    #[test]
    fn test_subscribe_decode_too_short_errors() {
        assert_eq!(
            Subscribe::decode(Bytes::from_static(&[0x00]), v311()),
            Err(Error::PacketTooShort)
        );
    }

    #[test]
    fn test_subscribe_rejects_invalid_filter_both_directions() {
        for bad in ["", "a/#/b", "sport+", "$share//x"] {
            let s = Subscribe::new(1, vec![sub(bad, QoS::AtMostOnce)]);
            let mut dst = BytesMut::new();
            assert_eq!(
                s.encode(&mut dst, v5()),
                Err(Error::TopicFilterInvalid),
                "{bad:?}"
            );
        }
        // On the wire: packet_id=1, no props, filter "a/#/b", options 0
        let mut src = BytesMut::new();
        src.put_u16(1);
        src.put_u8(0);
        put_utf8("a/#/b", &mut src).unwrap();
        src.put_u8(0);
        assert_eq!(
            Subscribe::decode(src.freeze(), v5()),
            Err(Error::TopicFilterInvalid)
        );
    }

    #[test]
    fn test_subscribe_shared_filter_round_trips() {
        let s = Subscribe::new(1, vec![sub("$share/group1/sport/#", QoS::AtLeastOnce)]);
        round_trip_subscribe(s, v5());
    }

    #[test]
    fn test_subscribe_v311_reserved_options_bits_error() {
        // v3.1.1 options byte is QoS only; bits 7-2 are reserved (MQTT-3-8.3-4).
        let s = Subscribe::new(1, vec![sub("t", QoS::AtMostOnce)]);
        let mut dst = BytesMut::new();
        s.encode(&mut dst, v311()).unwrap();
        let last = dst.len() - 1;
        dst[last] |= 0x04; // what v5 would call no_local
        assert_eq!(
            Subscribe::decode(dst.freeze(), v311()),
            Err(Error::MalformedPacket)
        );
    }

    #[test]
    fn test_suback_decode_empty_reason_codes_errors() {
        // packet_id only (v3.1.1) / packet_id + empty properties (v5).
        assert_eq!(
            SubAck::decode(Bytes::from_static(&[0x00, 0x01]), v311()),
            Err(Error::ProtocolError)
        );
        assert_eq!(
            SubAck::decode(Bytes::from_static(&[0x00, 0x01, 0x00]), v5()),
            Err(Error::ProtocolError)
        );
    }

    #[test]
    fn test_subscribe_v5_reserved_options_bits_error() {
        // Build a valid v5 subscribe then corrupt the options byte reserved bits
        let s = Subscribe::new(1, vec![sub("t", QoS::AtMostOnce)]);
        let mut dst = BytesMut::new();
        s.encode(&mut dst, v5()).unwrap();
        // options byte is the last byte; set reserved bit 7
        let last = dst.len() - 1;
        dst[last] |= 0x80;
        assert_eq!(
            Subscribe::decode(dst.freeze(), v5()),
            Err(Error::MalformedPacket)
        );
    }

    // ======================================================================
    // SubAck
    // ======================================================================

    fn round_trip_suback(sa: SubAck, ver: MqttVersion) {
        let mut dst = BytesMut::new();
        sa.encode(&mut dst, ver).unwrap();
        let decoded = SubAck::decode(dst.freeze(), ver).unwrap();
        assert_eq!(decoded, sa);
    }

    #[test]
    fn test_suback_encode_v311() {
        let sa = SubAck::new(
            3,
            vec![
                ReasonCode::Success, // GrantedQos0
                ReasonCode::GrantedQos1,
                ReasonCode::GrantedQos2,
                ReasonCode::UnspecifiedError, // failure
            ],
        );
        let mut dst = BytesMut::new();
        sa.encode(&mut dst, v311()).unwrap();
        assert_eq!(&dst[..], &[0x00, 0x03, 0x00, 0x01, 0x02, 0x80]);
    }

    #[test]
    fn test_suback_round_trip_v311() {
        round_trip_suback(
            SubAck::new(1, vec![ReasonCode::Success, ReasonCode::GrantedQos2]),
            v311(),
        );
    }

    #[test]
    fn test_suback_round_trip_v5() {
        round_trip_suback(
            SubAck::new(2, vec![ReasonCode::GrantedQos1, ReasonCode::NotAuthorized]),
            v5(),
        );
    }

    #[test]
    fn test_suback_encoded_size_v311() {
        let sa = SubAck::new(1, vec![ReasonCode::Success, ReasonCode::GrantedQos1]);
        // 2 (id) + 2 (reason codes)
        assert_eq!(sa.encoded_size(v311()), 4);
    }

    #[test]
    fn test_suback_encoded_size_v5() {
        let sa = SubAck::new(1, vec![ReasonCode::Success]);
        // 2 (id) + 1 (props VBI) + 1 (reason code)
        assert_eq!(sa.encoded_size(v5()), 4);
    }

    #[test]
    fn test_suback_encoded_size_matches_encode() {
        let sa = SubAck::new(
            9,
            vec![ReasonCode::GrantedQos2, ReasonCode::UnspecifiedError],
        );
        for ver in [v311(), v5()] {
            let mut dst = BytesMut::new();
            sa.encode(&mut dst, ver).unwrap();
            assert_eq!(dst.len(), sa.encoded_size(ver));
        }
    }

    #[test]
    fn test_suback_decode_too_short_errors() {
        assert_eq!(
            SubAck::decode(Bytes::from_static(&[0x00]), v311()),
            Err(Error::PacketTooShort)
        );
    }

    #[test]
    fn test_suback_decode_unknown_reason_code_errors() {
        // Second code (0x03) is undefined in both versions: reserved, so
        // Malformed, on v3; a Protocol Error on v5.
        assert_eq!(
            SubAck::decode(Bytes::from_static(&[0x00, 0x01, 0x00, 0x03]), v311()),
            Err(Error::MalformedPacket)
        );
        assert_eq!(
            SubAck::decode(Bytes::from_static(&[0x00, 0x01, 0x00, 0x00, 0x03]), v5()),
            Err(Error::ProtocolError)
        );
    }

    /// SUBACK has no shorthand form on v5: the property length is always
    /// present, so a body of just the packet identifier is too short, and a
    /// length that disagrees with what follows is rejected as elsewhere.
    #[test]
    fn test_suback_v5_decode_rejects_bad_property_length() {
        let cases: [(&[u8], Error); 4] = [
            // Packet identifier alone: the property length is missing.
            (&[0x00, 0x01], Error::PacketTooShort),
            // Property length claims 5 bytes with nothing after it.
            (&[0x00, 0x01, 0x05], Error::PacketTooShort),
            // The length is a continuation byte with no successor.
            (&[0x00, 0x01, 0x80], Error::PacketTooShort),
            // Non-minimal encoding of zero.
            (&[0x00, 0x01, 0x80, 0x00, 0x00], Error::MalformedVarLen),
        ];
        for (payload, err) in cases {
            assert_eq!(
                SubAck::decode(Bytes::copy_from_slice(payload), v5()),
                Err(err),
                "{payload:02X?}"
            );
        }
    }

    #[test]
    fn test_suback_v311_byte_values_match_reason_codes() {
        // v3.1.1 granted-QoS byte values match ReasonCode discriminants directly.
        let sa = SubAck::new(
            1,
            vec![
                ReasonCode::Success,          // 0x00
                ReasonCode::GrantedQos1,      // 0x01
                ReasonCode::GrantedQos2,      // 0x02
                ReasonCode::UnspecifiedError, // 0x80
            ],
        );
        let mut dst = BytesMut::new();
        sa.encode(&mut dst, v311()).unwrap();
        assert_eq!(&dst[2..], &[0x00, 0x01, 0x02, 0x80]);
    }

    // ---- Empty lists are rejected on encode as they are on decode ----

    #[test]
    fn test_subscribe_encode_empty_list_is_protocol_error() {
        let sub = Subscribe::new(1, vec![]);
        for ver in [v311(), v5()] {
            let mut dst = BytesMut::new();
            assert_eq!(sub.encode(&mut dst, ver), Err(Error::ProtocolError));
            assert!(dst.is_empty());
        }
    }

    #[test]
    fn test_suback_encode_empty_codes_is_protocol_error() {
        let ack = SubAck::new(1, vec![]);
        for ver in [v311(), v5()] {
            let mut dst = BytesMut::new();
            assert_eq!(ack.encode(&mut dst, ver), Err(Error::ProtocolError));
            assert!(dst.is_empty());
        }
    }

    #[test]
    fn test_subscribe_encode_rejects_second_subscription_identifier() {
        // A PUBLISH may carry several; a SUBSCRIBE only one (§3.8.2.1.2).
        let mut sub = Subscribe::new(1, vec![Subscription::new("a", QoS::QoS0)]);
        sub.properties.push(Property::SubscriptionIdentifier(1));
        let mut dst = BytesMut::new();
        assert!(sub.encode(&mut dst, v5()).is_ok(), "one is fine");
        sub.properties.push(Property::SubscriptionIdentifier(2));
        let mut dst = BytesMut::new();
        assert_eq!(sub.encode(&mut dst, v5()), Err(Error::ProtocolError));
    }

    #[test]
    fn test_subscribe_decode_rejects_second_subscription_identifier() {
        // packet id 1; props len 4: (0x0B, 1), (0x0B, 2); filter "a" qos 0
        let bytes: &[u8] = &[
            0x00, 0x01, 0x04, 0x0B, 0x01, 0x0B, 0x02, 0x00, 0x01, b'a', 0x00,
        ];
        assert_eq!(
            Subscribe::decode(Bytes::from_static(bytes), v5()),
            Err(Error::ProtocolError)
        );
        // With a single identifier the same layout decodes.
        let bytes: &[u8] = &[0x00, 0x01, 0x02, 0x0B, 0x01, 0x00, 0x01, b'a', 0x00];
        assert!(Subscribe::decode(Bytes::from_static(bytes), v5()).is_ok());
    }

    // ---- v3 SUBACK carries only the four v3 return codes (§3.9.3) ----

    #[test]
    fn test_is_v3_return_code() {
        assert!(SubAck::is_v3_return_code(ReasonCode::GrantedQos0));
        assert!(SubAck::is_v3_return_code(ReasonCode::GrantedQos1));
        assert!(SubAck::is_v3_return_code(ReasonCode::GrantedQos2));
        assert!(SubAck::is_v3_return_code(ReasonCode::UnspecifiedError));
        assert!(!SubAck::is_v3_return_code(ReasonCode::NotAuthorized));
        assert!(!SubAck::is_v3_return_code(ReasonCode::TopicFilterInvalid));
    }

    #[test]
    fn test_suback_v3_decode_rejects_v5_only_code() {
        // id 1, code 0x87 (NotAuthorized): valid in a v5 SUBACK, reserved in v3.
        let bytes: &[u8] = &[0x00, 0x01, 0x87];
        assert_eq!(
            SubAck::decode(Bytes::from_static(bytes), v311()),
            Err(Error::MalformedPacket)
        );
        assert_eq!(
            SubAck::decode(Bytes::from_static(bytes), MqttVersion::V3_1),
            Err(Error::MalformedPacket)
        );
        // 0x80 (Failure) is the v3 error code and stays accepted.
        let ok = SubAck::decode(Bytes::from_static(&[0x00, 0x01, 0x80]), v311()).unwrap();
        assert_eq!(ok.reason_codes, vec![ReasonCode::UnspecifiedError]);
    }

    #[test]
    fn test_suback_v3_decode_rejects_every_reserved_byte_as_malformed() {
        // On v3 every byte but the four return codes is reserved, so each is
        // Malformed, whether v5 defines it (0x87) or not (0x03, 0xFF).
        for ver in [MqttVersion::V3_1, v311()] {
            for b in 0..=u8::MAX {
                let body = Bytes::from(vec![0x00, 0x01, b]);
                let res = SubAck::decode(body, ver);
                if matches!(b, 0x00..=0x02 | 0x80) {
                    assert!(res.is_ok(), "{ver} {b:#04x}");
                } else {
                    assert_eq!(res, Err(Error::MalformedPacket), "{ver} {b:#04x}");
                }
            }
        }
    }

    #[test]
    fn test_suback_v5_decode_undefined_code_is_protocol_error() {
        // On v5 a byte the specification does not define is a Protocol Error
        // (see `ReasonCode::try_from`), unlike the same byte on v3.
        // id 1, no properties, code 0x03.
        let bytes: &[u8] = &[0x00, 0x01, 0x00, 0x03];
        assert_eq!(
            SubAck::decode(Bytes::from_static(bytes), v5()),
            Err(Error::ProtocolError)
        );
    }

    #[test]
    fn test_suback_v3_encode_rejects_v5_only_code() {
        let ack = SubAck::new(1, vec![ReasonCode::GrantedQos1, ReasonCode::NotAuthorized]);
        let mut dst = BytesMut::new();
        assert_eq!(ack.encode(&mut dst, v311()), Err(Error::MalformedPacket));
        let mut dst = BytesMut::new();
        assert!(ack.encode(&mut dst, v5()).is_ok());
    }

    // ---- with_properties ----

    fn user_prop(k: &str, v: &str) -> Property {
        Property::UserProperty(k.into(), v.into())
    }

    fn sub_id_props(id: u32) -> Properties {
        let mut props = Properties::new();
        props.push(Property::SubscriptionIdentifier(id));
        props
    }

    #[test]
    fn test_subscribe_with_properties_keeps_all_arguments() {
        let subs = vec![Subscription::new("a/b", QoS::AtLeastOnce)];
        let sub = Subscribe::with_properties(7, subs.clone(), sub_id_props(5));
        assert_eq!(sub.packet_id, 7);
        assert_eq!(sub.subscriptions, subs);
        assert_eq!(
            sub.properties.get(PropertyId::SubscriptionIdentifier),
            Some(&Property::SubscriptionIdentifier(5))
        );
    }

    #[test]
    fn test_subscribe_with_properties_empty_matches_new() {
        let subs = vec![Subscription::new("a", QoS::AtMostOnce)];
        assert_eq!(
            Subscribe::with_properties(1, subs.clone(), Properties::new()),
            Subscribe::new(1, subs)
        );
    }

    #[test]
    fn test_subscribe_with_properties_round_trip_v5() {
        let mut props = sub_id_props(9);
        props.push(user_prop("a", "1"));
        props.push(user_prop("b", "2"));
        let sub = Subscribe::with_properties(
            42,
            vec![
                Subscription::new("a/+", QoS::AtLeastOnce),
                Subscription::new("b/#", QoS::ExactlyOnce),
            ],
            props,
        );

        let mut dst = BytesMut::new();
        sub.encode(&mut dst, v5()).unwrap();
        assert_eq!(dst.len(), sub.encoded_size(v5()));
        assert_eq!(Subscribe::decode(dst.freeze(), v5()).unwrap(), sub);
    }

    #[test]
    fn test_subscribe_with_properties_on_v3_is_an_error() {
        let sub = Subscribe::with_properties(
            1,
            vec![Subscription::new("a", QoS::AtMostOnce)],
            sub_id_props(1),
        );
        let mut dst = BytesMut::new();
        assert_eq!(sub.encode(&mut dst, v311()), Err(Error::ProtocolError));
    }

    /// A repeated SubscriptionIdentifier is allowed in a PUBLISH but not in a
    /// SUBSCRIBE (§3.8.2.1.2).
    #[test]
    fn test_subscribe_with_properties_rejects_repeated_subscription_identifier() {
        let mut props = sub_id_props(1);
        props.push(Property::SubscriptionIdentifier(2));
        let sub =
            Subscribe::with_properties(1, vec![Subscription::new("a", QoS::AtMostOnce)], props);
        let mut dst = BytesMut::new();
        assert_eq!(sub.encode(&mut dst, v5()), Err(Error::ProtocolError));
    }

    #[test]
    fn test_subscribe_with_properties_rejects_a_property_not_allowed_here() {
        let mut props = Properties::new();
        props.push(Property::ReasonString("why".into()));
        let sub =
            Subscribe::with_properties(1, vec![Subscription::new("a", QoS::AtMostOnce)], props);
        let mut dst = BytesMut::new();
        assert_eq!(sub.encode(&mut dst, v5()), Err(Error::MalformedPacket));
    }

    fn reason_props(text: &str) -> Properties {
        let mut props = Properties::new();
        props.push(Property::ReasonString(text.into()));
        props
    }

    #[test]
    fn test_suback_with_properties_keeps_all_arguments() {
        let codes = vec![ReasonCode::GrantedQos1, ReasonCode::NotAuthorized];
        let ack = SubAck::with_properties(3, codes.clone(), reason_props("partly denied"));
        assert_eq!(ack.packet_id, 3);
        assert_eq!(ack.reason_codes, codes);
        assert_eq!(
            ack.properties.get(PropertyId::ReasonString),
            Some(&Property::ReasonString("partly denied".into()))
        );
    }

    #[test]
    fn test_suback_with_properties_empty_matches_new() {
        let codes = vec![ReasonCode::GrantedQos0];
        assert_eq!(
            SubAck::with_properties(1, codes.clone(), Properties::new()),
            SubAck::new(1, codes)
        );
    }

    #[test]
    fn test_suback_with_properties_round_trip_v5() {
        let mut props = reason_props("one filter refused");
        props.push(user_prop("k", "v"));
        let ack = SubAck::with_properties(
            8,
            vec![ReasonCode::GrantedQos2, ReasonCode::NotAuthorized],
            props,
        );

        let mut dst = BytesMut::new();
        ack.encode(&mut dst, v5()).unwrap();
        assert_eq!(dst.len(), ack.encoded_size(v5()));
        assert_eq!(SubAck::decode(dst.freeze(), v5()).unwrap(), ack);
    }

    #[test]
    fn test_suback_with_properties_on_v3_is_an_error() {
        let ack = SubAck::with_properties(1, vec![ReasonCode::GrantedQos0], reason_props("no"));
        let mut dst = BytesMut::new();
        assert_eq!(ack.encode(&mut dst, v311()), Err(Error::ProtocolError));
    }

    #[test]
    fn test_suback_with_properties_rejects_a_property_not_allowed_here() {
        let mut props = Properties::new();
        props.push(Property::SubscriptionIdentifier(1));
        let ack = SubAck::with_properties(1, vec![ReasonCode::GrantedQos0], props);
        let mut dst = BytesMut::new();
        assert_eq!(ack.encode(&mut dst, v5()), Err(Error::MalformedPacket));
    }

    // ---- the SUBACK's reason-code set, checked by the struct itself ----

    #[test]
    fn test_suback_rejects_a_code_not_allowed_in_suback() {
        // 0x86 Bad User Name or Password is a CONNACK code (§3.9.3).
        let ack = SubAck::new(
            1,
            vec![ReasonCode::GrantedQos0, ReasonCode::BadUserNameOrPassword],
        );
        let mut dst = BytesMut::new();
        assert_eq!(ack.encode(&mut dst, v5()), Err(Error::ProtocolError));

        let bytes: &[u8] = &[0x00, 0x01, 0x00, 0x00, 0x86];
        assert_eq!(
            SubAck::decode(Bytes::from_static(bytes), v5()),
            Err(Error::ProtocolError)
        );
    }
}
