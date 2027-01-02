// paho-mqtt-codec/src/disconnect.rs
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

//! MQTT DISCONNECT packet.
//!
//! DISCONNECT is sent by either the client or the broker to signal a clean
//! session end.
//!
//! Wire format has an important shorthand shared by all versions: when the
//! reason code is `NormalDisconnection` (0x00) and there are no properties,
//! the remaining_length is 0 (the payload is omitted entirely). This means a
//! v3 DISCONNECT and a v5 normal-disconnect are byte-identical on the
//! wire.

use crate::{
    Error, MqttVersion, PacketType, Properties, PropertyId, ReasonCode, Result, wire::expect_end,
};
use bytes::{Buf, BufMut, Bytes};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/////////////////////////////////////////////////////////////////////////////

/// A DISCONNECT packet, unified across MQTT v3.1, v3.1.1, and v5.
///
/// In v3, DISCONNECT carries no payload at all — `reason_code` is always
/// `NormalDisconnection` and `properties` is always empty on the wire.
/// In v5, a reason code and optional properties may be present, but if both
/// are absent the wire form is identical to v3.
///
/// The default is a normal disconnection with no properties, which encodes to
/// an empty body on every version.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct Disconnect {
    /// Disconnect reason code (v5 only; always `NormalDisconnection` for v3).
    pub reason_code: ReasonCode,
    /// MQTT v5 properties; empty on v3 connections.
    pub properties: Properties,
}

impl Disconnect {
    /// Creates a normal DISCONNECT, valid on any version.
    ///
    /// A v3 DISCONNECT is nothing but its fixed header, and this is what v5
    /// encodes in its zero-length shorthand form. Same as
    /// [`Disconnect::default`].
    pub fn new() -> Self {
        Self::default()
    }

    /// The human-readable reason for the disconnect (v5 `ReasonString`), for
    /// diagnostics only; `None` if absent or on v3.
    pub fn reason_string(&self) -> Option<&str> {
        self.properties.get_str(PropertyId::ReasonString)
    }

    /// Another server the client should use instead (v5 `ServerReference`),
    /// sent by a server alongside `UseAnotherServer` or `ServerMoved`
    /// (§3.14.2.2.5); `None` if absent or on v3.
    pub fn server_reference(&self) -> Option<&str> {
        self.properties.get_str(PropertyId::ServerReference)
    }

    /// The Session Expiry Interval the client sets with its DISCONNECT (v5
    /// `SessionExpiryInterval`), replacing the one from the CONNECT; `None`
    /// if absent or on v3. A server must not send it (MQTT-3.14.2-2).
    pub fn session_expiry_interval(&self) -> Option<u32> {
        self.properties.get_session_expiry_interval()
    }

    /// Creates a DISCONNECT carrying an MQTT v5 reason code and properties.
    ///
    /// v5 only.
    ///
    /// Only `ReasonString`, `ServerReference`, `SessionExpiryInterval`, and
    /// `UserProperty` are permitted here (§3.14.2.2); [`encode`](Self::encode)
    /// rejects anything else. Properties cannot be sent on a v3 connection at
    /// all, so encoding a non-empty list for v3 is an error rather than a
    /// silent drop — use [`new`](Self::new) for a DISCONNECT that must work on
    /// either version.
    ///
    /// `properties` accepts anything that converts into [`Properties`] — a collection, `None` or `Some`, a
    /// [`PropertiesBuilder`](crate::PropertiesBuilder), or a `Vec`, array or slice of
    /// [`Property`](crate::Property). A reason code with no
    /// properties is its own one-byte wire form (§3.14.2.2.1), so `None` is
    /// the usual way to build the DISCONNECT a server sends when it just
    /// wants to say why.
    pub fn with_properties<P>(reason_code: ReasonCode, properties: P) -> Self
    where
        P: Into<Properties>,
    {
        Self {
            reason_code,
            properties: properties.into(),
        }
    }

    /// Returns the remaining-length byte count for version, `ver`.
    ///
    /// When `reason_code` is `NormalDisconnection` and `properties` is empty,
    /// returns 0 regardless of version (shorthand form).
    pub fn encoded_size(&self, ver: MqttVersion) -> usize {
        if ver != MqttVersion::V5 {
            return 0;
        }
        match (self.reason_code, self.properties.is_empty()) {
            (ReasonCode::NormalDisconnection, true) => 0,
            (_, true) => 1,
            _ => 1 + self.properties.encoded_size(ver),
        }
    }

    /// Encodes the variable header and payload into `dst`.
    ///
    /// Uses the shortest v5 form permitted: nothing for a normal disconnect
    /// with no properties, just the reason code when there are no
    /// properties, otherwise the full form.
    ///
    /// A v3 DISCONNECT has no body at all, so on v3 both a `reason_code`
    /// other than `NormalDisconnection` and a non-empty `properties` are
    /// [`Error::ProtocolError`] — neither has
    /// anywhere to go. See the crate documentation on version mismatches.
    ///
    /// A reason code a DISCONNECT may not carry (§3.14.2.1; see
    /// [`ReasonCode::is_allowed_in`]) is also [`Error::ProtocolError`].
    ///
    /// On error `dst` may hold part of the packet; see
    /// [encoding errors](crate#encoding-errors).
    pub fn encode<B: BufMut>(&self, dst: &mut B, ver: MqttVersion) -> Result<()> {
        self.reason_code.check_allowed_in(PacketType::Disconnect)?;
        if ver != MqttVersion::V5 {
            // A v3 DISCONNECT is the fixed header and nothing else; a reason
            // code or properties cannot be expressed.
            if self.reason_code != ReasonCode::NormalDisconnection {
                return Err(Error::ProtocolError);
            }
            return self.properties.encode(dst, ver);
        }
        match (self.reason_code, self.properties.is_empty()) {
            (ReasonCode::NormalDisconnection, true) => {}
            (rc, true) => dst.put_u8(rc as u8),
            (rc, false) => {
                dst.put_u8(rc as u8);
                self.properties.check_context(PacketType::Disconnect)?;
                self.properties.encode(dst, ver)?;
            }
        }
        Ok(())
    }

    /// Decodes from the raw `payload` bytes for the given version, `ver`.
    ///
    /// A v3 DISCONNECT has no body; any payload at all is
    /// [`MalformedPacket`](crate::Error::MalformedPacket). On v5, a reason
    /// code a DISCONNECT may not carry (§3.14.2.1) is a
    /// [`ProtocolError`](crate::Error::ProtocolError).
    pub fn decode(mut payload: Bytes, ver: MqttVersion) -> Result<Self> {
        if ver != MqttVersion::V5 {
            expect_end(&payload)?;
            return Ok(Self::default());
        }
        // Empty payload (shorthand or v3) → NormalDisconnection, no props.
        if payload.is_empty() {
            return Ok(Self::default());
        }

        let reason_code = ReasonCode::try_from(payload.get_u8())?;
        // Property length is omitted when the remaining length < 2.
        let properties = if payload.is_empty() {
            Properties::new()
        } else {
            Properties::decode_in(&mut payload, ver, PacketType::Disconnect)?
        };
        expect_end(&payload)?;
        reason_code.check_allowed_in(PacketType::Disconnect)?;

        Ok(Self {
            reason_code,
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
    use crate::{Error, Property, PropertyId};
    use bytes::BytesMut;

    fn v311() -> MqttVersion {
        MqttVersion::V3_1_1
    }

    fn v5() -> MqttVersion {
        MqttVersion::V5
    }

    fn round_trip(d: Disconnect, ver: MqttVersion) {
        let mut dst = BytesMut::new();
        d.encode(&mut dst, ver).unwrap();
        let decoded = Disconnect::decode(dst.freeze(), ver).unwrap();
        assert_eq!(decoded, d);
    }

    #[test]
    fn test_disconnect_v5_decode_reason_code_no_props() {
        // Remaining length 1: reason code only, no property length.
        let payload = Bytes::from_static(&[0x8E]);
        let d = Disconnect::decode(payload, v5()).unwrap();
        assert_eq!(d.reason_code, ReasonCode::SessionTakenOver);
        assert!(d.properties.is_empty());
    }

    #[test]
    fn test_disconnect_v5_decode_unknown_reason_code_errors() {
        assert_eq!(
            Disconnect::decode(Bytes::from_static(&[0xA3]), v5()),
            Err(Error::ProtocolError)
        );
    }

    // ---- the shorthand form's invalid cousins ----

    /// An empty DISCONNECT body, and a one-byte body, are the shorthands. A
    /// body that goes on must then be consistent: a property length longer
    /// than what follows it, a truncated or non-minimal length, or a byte past
    /// the properties are each rejected.
    #[test]
    fn test_disconnect_v5_decode_rejects_bad_property_length() {
        let cases: [(&[u8], Error); 4] = [
            // Property length claims 5 bytes with nothing after it.
            (&[0x00, 0x05], Error::PacketTooShort),
            // The length is a continuation byte with no successor.
            (&[0x00, 0x80], Error::PacketTooShort),
            // Non-minimal encoding of zero.
            (&[0x00, 0x80, 0x00], Error::MalformedVarLen),
            // Honest length of zero, then a byte that cannot be there.
            (&[0x00, 0x00, 0xFF], Error::MalformedPacket),
        ];
        for (payload, err) in cases {
            assert_eq!(
                Disconnect::decode(Bytes::copy_from_slice(payload), v5()),
                Err(err),
                "{payload:02X?}"
            );
        }
    }

    /// An explicit property length of zero is the long spelling of the
    /// one-byte shorthand and yields the same packet.
    #[test]
    fn test_disconnect_v5_decode_explicit_empty_properties_matches_shorthand() {
        let short = Disconnect::decode(Bytes::from_static(&[0x00]), v5()).unwrap();
        let long = Disconnect::decode(Bytes::from_static(&[0x00, 0x00]), v5()).unwrap();
        assert_eq!(short, long);
        assert_eq!(short, Disconnect::new());
    }

    // ---- v3.1.1 ----

    #[test]
    fn test_disconnect_v311_encodes_empty() {
        let d = Disconnect::default();
        let mut dst = BytesMut::new();
        d.encode(&mut dst, v311()).unwrap();
        assert!(dst.is_empty());
    }

    #[test]
    fn test_disconnect_v311_encoded_size_zero() {
        assert_eq!(Disconnect::default().encoded_size(v311()), 0);
    }

    #[test]
    fn test_disconnect_v311_round_trip() {
        round_trip(Disconnect::default(), v311());
    }

    /// A v3 DISCONNECT has no body, so a reason code is refused rather than
    /// dropped: the caller believes they are saying why, and silently they
    /// would not be.
    #[test]
    fn test_disconnect_v311_rejects_a_reason_code() {
        let d = Disconnect::with_properties(ReasonCode::NotAuthorized, None);
        let mut dst = BytesMut::new();
        assert_eq!(d.encode(&mut dst, v311()), Err(Error::ProtocolError));
        // `NormalDisconnection` is the one code v3 can express, as nothing.
        let mut dst = BytesMut::new();
        Disconnect::new().encode(&mut dst, v311()).unwrap();
        assert!(dst.is_empty());
    }

    // ---- v5 shorthand (reason=Normal, no props) ----

    #[test]
    fn test_disconnect_v5_normal_encodes_empty() {
        let d = Disconnect::default();
        let mut dst = BytesMut::new();
        d.encode(&mut dst, v5()).unwrap();
        assert!(dst.is_empty());
    }

    #[test]
    fn test_disconnect_v5_normal_encoded_size_zero() {
        assert_eq!(Disconnect::default().encoded_size(v5()), 0);
    }

    #[test]
    fn test_disconnect_v5_normal_round_trip() {
        round_trip(Disconnect::default(), v5());
    }

    // ---- v5 full form ----

    #[test]
    fn test_disconnect_v5_reason_code_encoded() {
        let d = Disconnect::with_properties(ReasonCode::SessionTakenOver, None);
        let mut dst = BytesMut::new();
        d.encode(&mut dst, v5()).unwrap();
        // Reason code only; the property length is omitted when empty.
        assert_eq!(&dst[..], &[ReasonCode::SessionTakenOver as u8]);
    }

    #[test]
    fn test_disconnect_v5_encoded_size_with_reason() {
        let d = Disconnect::with_properties(ReasonCode::SessionTakenOver, None);
        // Reason code only; the property length is omitted when empty.
        assert_eq!(d.encoded_size(v5()), 1);
    }

    #[test]
    fn test_disconnect_v5_round_trip_reason() {
        round_trip(
            Disconnect::with_properties(ReasonCode::SessionTakenOver, None),
            v5(),
        );
    }

    #[test]
    fn test_disconnect_v5_round_trip_not_authorized() {
        round_trip(
            Disconnect::with_properties(ReasonCode::NotAuthorized, None),
            v5(),
        );
    }

    #[test]
    fn test_disconnect_v5_encoded_size_matches_encode() {
        let d = Disconnect::with_properties(ReasonCode::ServerBusy, None);
        let mut dst = BytesMut::new();
        d.encode(&mut dst, v5()).unwrap();
        assert_eq!(dst.len(), d.encoded_size(v5()));
    }

    /// The derived default must be a *normal* disconnection: the shorthand
    /// encoding and both `decode` shortcuts depend on it. Deriving gets this
    /// from `ReasonCode`'s own default, so pin it here rather than trust that
    /// it stays put.
    #[test]
    fn test_default_is_normal_disconnection_with_no_properties() {
        let d = Disconnect::default();
        assert_eq!(d.reason_code, ReasonCode::NormalDisconnection);
        assert_eq!(d.reason_code, ReasonCode::Success, "the two are one code");
        assert!(d.properties.is_empty());
        assert_eq!(d, Disconnect::new());
        assert_eq!(
            d,
            Disconnect::with_properties(ReasonCode::NormalDisconnection, None)
        );
    }

    // ---- new ----

    #[test]
    fn test_new_is_the_version_neutral_shorthand() {
        let d = Disconnect::new();
        assert_eq!(d, Disconnect::default());
        assert_eq!(d.reason_code, ReasonCode::NormalDisconnection);
        assert!(d.properties.is_empty());
        // Nothing but the fixed header, on either version.
        for ver in [v311(), v5()] {
            assert_eq!(d.encoded_size(ver), 0);
            let mut dst = BytesMut::new();
            d.encode(&mut dst, ver).unwrap();
            assert!(dst.is_empty(), "{ver}");
        }
    }

    // ---- with_properties ----

    #[test]
    fn test_with_properties_none_keeps_only_the_reason_code() {
        let d = Disconnect::with_properties(ReasonCode::ServerBusy, None);
        assert_eq!(d.reason_code, ReasonCode::ServerBusy);
        assert!(d.properties.is_empty());
    }

    /// A normal disconnection is the shorthand however it was built.
    #[test]
    fn test_with_properties_normal_and_none_matches_new() {
        assert_eq!(
            Disconnect::with_properties(ReasonCode::NormalDisconnection, None),
            Disconnect::new()
        );
    }

    #[test]
    fn test_with_properties_none_round_trip_v5() {
        for rc in [
            ReasonCode::NormalDisconnection,
            ReasonCode::DisconnectWithWillMessage,
            ReasonCode::ServerBusy,
            ReasonCode::SessionTakenOver,
        ] {
            let d = Disconnect::with_properties(rc, None);
            let mut dst = BytesMut::new();
            d.encode(&mut dst, v5()).unwrap();
            assert_eq!(dst.len(), d.encoded_size(v5()));
            round_trip(d, v5());
        }
    }

    /// A reason code and properties are refused alike on v3: both are v5-only
    /// fields with nowhere to go in a body the version defines as empty.
    #[test]
    fn test_v5_only_fields_are_refused_alike_on_v3() {
        for d in [
            Disconnect::with_properties(ReasonCode::ServerBusy, None),
            Disconnect::with_properties(ReasonCode::NormalDisconnection, reason_props("bye")),
        ] {
            let mut dst = BytesMut::new();
            assert_eq!(d.encode(&mut dst, v311()), Err(Error::ProtocolError));
        }
    }

    /// A ReasonString, as a server explaining itself would send.
    fn reason_props(text: &str) -> Properties {
        let mut props = Properties::new();
        props.push(Property::ReasonString(text.into()));
        props
    }

    #[test]
    fn test_with_properties_keeps_both_arguments() {
        let d = Disconnect::with_properties(ReasonCode::ServerBusy, reason_props("try later"));
        assert_eq!(d.reason_code, ReasonCode::ServerBusy);
        assert_eq!(
            d.properties.get(PropertyId::ReasonString),
            Some(&Property::ReasonString("try later".into()))
        );
    }

    /// `None` and an empty `Properties` build the same packet, shorthand
    /// encoding included.
    #[test]
    fn test_with_properties_none_matches_empty() {
        let a = Disconnect::with_properties(ReasonCode::SessionTakenOver, None);
        let b = Disconnect::with_properties(ReasonCode::SessionTakenOver, Properties::new());
        assert_eq!(a, b);

        // Reason code only: 1 byte, no property length (§3.14.2.2.1).
        assert_eq!(a.encoded_size(v5()), 1);
        let mut dst = BytesMut::new();
        a.encode(&mut dst, v5()).unwrap();
        assert_eq!(&dst[..], &[ReasonCode::SessionTakenOver as u8]);
    }

    #[test]
    fn test_with_properties_round_trip_v5() {
        let d = Disconnect::with_properties(
            ReasonCode::ServerShuttingDown,
            reason_props("maintenance"),
        );

        let mut dst = BytesMut::new();
        d.encode(&mut dst, v5()).unwrap();
        assert_eq!(
            dst.len(),
            d.encoded_size(v5()),
            "size must match the encoding"
        );

        let decoded = Disconnect::decode(dst.freeze(), v5()).unwrap();
        assert_eq!(decoded, d);
    }

    /// A DISCONNECT with several properties, including a repeated
    /// UserProperty, survives the round trip in order.
    #[test]
    fn test_with_properties_multiple_round_trip_v5() {
        let mut props = reason_props("going away");
        props.push(Property::SessionExpiryInterval(120));
        props.push(Property::UserProperty("a".into(), "1".into()));
        props.push(Property::UserProperty("b".into(), "2".into()));
        let d = Disconnect::with_properties(ReasonCode::NormalDisconnection, props);

        let mut dst = BytesMut::new();
        d.encode(&mut dst, v5()).unwrap();
        assert_eq!(dst.len(), d.encoded_size(v5()));

        let decoded = Disconnect::decode(dst.freeze(), v5()).unwrap();
        assert_eq!(decoded, d);
        assert_eq!(decoded.properties.len(), 4);
    }

    /// Even `NormalDisconnection` gets the full form once it has something to
    /// say, rather than the empty shorthand.
    #[test]
    fn test_with_properties_defeats_the_shorthand() {
        let d = Disconnect::with_properties(ReasonCode::NormalDisconnection, reason_props("bye"));
        assert!(d.encoded_size(v5()) > 1);

        let mut dst = BytesMut::new();
        d.encode(&mut dst, v5()).unwrap();
        assert_eq!(dst[0], ReasonCode::NormalDisconnection as u8);
        assert!(!dst[1..].is_empty(), "the properties must be on the wire");
    }

    /// v3 has no properties, so encoding a non-empty list for it fails rather
    /// than dropping them.
    ///
    /// The all-or-nothing guarantee belongs to `Packet::encode`, not to this
    /// method, so the buffer is checked through the packet.
    #[test]
    fn test_with_properties_on_v3_is_an_error() {
        let d = Disconnect::with_properties(ReasonCode::NormalDisconnection, reason_props("bye"));
        let mut dst = BytesMut::new();
        assert_eq!(d.encode(&mut dst, v311()), Err(Error::ProtocolError));

        let mut dst = BytesMut::from(&b"before"[..]);
        assert_eq!(
            crate::Packet::Disconnect(d).encode(&mut dst, v311()),
            Err(Error::ProtocolError)
        );
        assert_eq!(&dst[..], b"before", "nothing partial is left behind");
    }

    /// A property the specification does not allow in a DISCONNECT is
    /// rejected when the packet is encoded (§2.2.2.2).
    #[test]
    fn test_with_properties_rejects_a_property_not_allowed_here() {
        let mut props = Properties::new();
        props.push(Property::ContentType("text/plain".into()));
        let d = Disconnect::with_properties(ReasonCode::NormalDisconnection, props);
        let mut dst = BytesMut::new();
        assert_eq!(d.encode(&mut dst, v5()), Err(Error::MalformedPacket));
    }

    #[test]
    fn test_property_accessors() {
        let d = Disconnect::new();
        assert_eq!(d.reason_string(), None);
        assert_eq!(d.server_reference(), None);
        assert_eq!(d.session_expiry_interval(), None);

        let d = Disconnect::with_properties(
            ReasonCode::UseAnotherServer,
            [
                Property::ReasonString("maintenance".into()),
                Property::ServerReference("mqtt2.example.com".into()),
            ],
        );
        assert_eq!(d.reason_string(), Some("maintenance"));
        assert_eq!(d.server_reference(), Some("mqtt2.example.com"));

        let d = Disconnect::with_properties(
            ReasonCode::NormalDisconnection,
            [Property::SessionExpiryInterval(60)],
        );
        assert_eq!(d.session_expiry_interval(), Some(60));
    }

    // ---- the DISCONNECT's reason-code set, checked by the struct itself ----

    #[test]
    fn test_disconnect_rejects_a_code_not_allowed_in_disconnect() {
        // GrantedQos1 is a SUBACK code (§3.14.2.1).
        let d = Disconnect::with_properties(ReasonCode::GrantedQos1, None);
        let mut dst = BytesMut::new();
        assert_eq!(d.encode(&mut dst, v5()), Err(Error::ProtocolError));

        assert_eq!(
            Disconnect::decode(Bytes::from_static(&[0x01]), v5()),
            Err(Error::ProtocolError)
        );
    }
}
