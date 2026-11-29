// paho-mqtt-codec/fuzz/fuzz_targets/roundtrip.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.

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

//! Structure-aware fuzz target: builds *valid* packets from arbitrary bytes
//! and checks the encoder's invariants.
//!
//! Where `decode` mutates wire bytes and mostly exercises rejection paths,
//! this target starts from well-formed `Packet` values so every iteration
//! reaches the encoder and a successful decode. It checks that:
//!
//! - `encode` produces exactly `encoded_size()` bytes,
//! - `encode_to_bytes` and `encode_split` (header + payload) produce the
//!   same bytes as `encode`,
//! - framing consumes exactly the encoded bytes, and
//! - decoding yields a packet equal to the one encoded.
//!
//! Generated values stay inside what the specification allows (string
//! lengths, no U+0000, valid property ranges, no duplicate non-repeatable
//! properties, packet IDs ≠ 0, …) so a decode failure is a real bug.

#![no_main]

use arbitrary::{Result as AResult, Unstructured};
use bytes::{Bytes, BytesMut};
use libfuzzer_sys::fuzz_target;
use paho_mqtt_codec::{
    Auth, ConnAck, Connect, Disconnect, MqttVersion, Packet, PacketType, Properties,
    Property, PropertyContext, PropertyId, PubAck, Publish,
    QoS, RawPacket, ReasonCode, RetainHandling, SubAck, Subscribe, Subscription, UnsubAck,
    Unsubscribe, Will, topic,
};

// ---- primitive generators ------------------------------------------------

/// Payload sizes are kept modest so the target spends its time on
/// structure, not on copying megabytes.
const MAX_BLOB: usize = 4096;

fn version(u: &mut Unstructured) -> AResult<MqttVersion> {
    Ok(*u.choose(&[MqttVersion::V3_1, MqttVersion::V3_1_1, MqttVersion::V5])?)
}

fn qos(u: &mut Unstructured) -> AResult<QoS> {
    Ok(match u.int_in_range(0u8..=2)? {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    })
}

/// A UTF-8 string that is legal on the wire: ≤ 65 535 bytes, no U+0000.
fn utf8(u: &mut Unstructured, max: usize) -> AResult<String> {
    let s: &str = u.arbitrary()?;
    let mut s: String = s.chars().filter(|&c| c != '\0').collect();
    while s.len() > max {
        s.pop();
    }
    Ok(s)
}

/// A topic *name*: non-empty, no wildcards.
fn topic_name(u: &mut Unstructured) -> AResult<String> {
    let mut t: String = utf8(u, 256)?
        .chars()
        .filter(|&c| c != '+' && c != '#')
        .collect();
    if t.is_empty() {
        t.push('t');
    }
    Ok(t)
}

/// A valid topic filter: levels of wildcard-free text, `+`, or a trailing
/// `#`, optionally wrapped as a shared subscription.
fn topic_filter(u: &mut Unstructured) -> AResult<String> {
    let n_levels = u.int_in_range(1..=5)?;
    let mut levels: Vec<String> = Vec::with_capacity(n_levels);
    for i in 0..n_levels {
        let last = i + 1 == n_levels;
        levels.push(match u.int_in_range(0u8..=3)? {
            0 => "+".to_string(),
            1 if last => "#".to_string(),
            _ => utf8(u, 32)?
                .chars()
                .filter(|&c| c != '+' && c != '#' && c != '/')
                .collect(),
        });
    }
    let mut f = levels.join("/");
    if f.is_empty() {
        // A lone empty level is the one shape that is not a valid filter.
        f.push('t');
    }
    if f.starts_with(topic::SHARE_PREFIX) {
        // Anything starting with "$share/" is parsed as a shared subscription;
        // a first level that happens to be "$share" must not masquerade as one.
        f.insert(0, 'x');
    }
    if u.arbitrary()? {
        let share: String = utf8(u, 16)?
            .chars()
            .filter(|&c| c != '+' && c != '#' && c != '/')
            .collect();
        let share = if share.is_empty() {
            "g".to_string()
        }
        else {
            share
        };
        f = format!("{}{share}/{f}", topic::SHARE_PREFIX);
    }
    debug_assert!(topic::validate_filter(&f, MqttVersion::V5).is_ok(), "{f:?}");
    Ok(f)
}

fn blob(u: &mut Unstructured, max: usize) -> AResult<Bytes> {
    let n = u.int_in_range(0..=max)?;
    Ok(Bytes::from(u.bytes(n.min(u.len()))?.to_vec()))
}

fn packet_id(u: &mut Unstructured) -> AResult<u16> {
    u.int_in_range(1..=u16::MAX)
}

/// A reason code the specification allows in packets of type `ty`.
fn reason_code(u: &mut Unstructured, ty: PacketType) -> AResult<ReasonCode> {
    // Every defined code, filtered to the packet's allowed set.
    const CODES: [u8; 43] = [
        0x00, 0x01, 0x02, 0x04, 0x10, 0x11, 0x18, 0x19, 0x80, 0x81, 0x82, 0x83, 0x84, 0x85,
        0x86, 0x87, 0x88, 0x89, 0x8A, 0x8B, 0x8C, 0x8D, 0x8E, 0x8F, 0x90, 0x91, 0x92, 0x93,
        0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9A, 0x9B, 0x9C, 0x9D, 0x9E, 0x9F, 0xA0, 0xA1,
        0xA2,
    ];
    let allowed: Vec<ReasonCode> = CODES
        .iter()
        .map(|&b| ReasonCode::try_from(b).unwrap())
        .filter(|rc| rc.is_allowed_in(ty))
        .collect();
    Ok(*u.choose(&allowed)?)
}

// ---- properties ------------------------------------------------------------

const ALL_IDS: [PropertyId; 27] = [
    PropertyId::PayloadFormatIndicator,
    PropertyId::MessageExpiryInterval,
    PropertyId::ContentType,
    PropertyId::ResponseTopic,
    PropertyId::CorrelationData,
    PropertyId::SubscriptionIdentifier,
    PropertyId::SessionExpiryInterval,
    PropertyId::AssignedClientIdentifier,
    PropertyId::ServerKeepAlive,
    PropertyId::AuthenticationMethod,
    PropertyId::AuthenticationData,
    PropertyId::RequestProblemInformation,
    PropertyId::WillDelayInterval,
    PropertyId::RequestResponseInformation,
    PropertyId::ResponseInformation,
    PropertyId::ServerReference,
    PropertyId::ReasonString,
    PropertyId::ReceiveMaximum,
    PropertyId::TopicAliasMaximum,
    PropertyId::TopicAlias,
    PropertyId::MaximumQoS,
    PropertyId::RetainAvailable,
    PropertyId::UserProperty,
    PropertyId::MaximumPacketSize,
    PropertyId::WildcardSubscriptionAvailable,
    PropertyId::SubscriptionIdentifierAvailable,
    PropertyId::SharedSubscriptionAvailable,
];

/// A property whose value is valid for its identifier.
///
/// One arm per identifier: the variant decides the payload type, so the
/// generator cannot produce a property whose value contradicts its
/// identifier — it could not be written down. The ranges are the
/// specification's, so what comes out of here is a property the encoder will
/// accept, which is what makes a round-trip failure meaningful.
fn property(u: &mut Unstructured, id: PropertyId) -> AResult<Property> {
    use PropertyId as Id;

    // The eight one-byte properties the specification restricts to 0 or 1.
    let flag = |u: &mut Unstructured| u.int_in_range(0..=1u8);

    Ok(match id {
        Id::PayloadFormatIndicator => Property::PayloadFormatIndicator(flag(u)?),
        Id::RequestProblemInformation => Property::RequestProblemInformation(flag(u)?),
        Id::RequestResponseInformation => Property::RequestResponseInformation(flag(u)?),
        Id::MaximumQoS => Property::MaximumQoS(flag(u)?),
        Id::RetainAvailable => Property::RetainAvailable(flag(u)?),
        Id::WildcardSubscriptionAvailable => Property::WildcardSubscriptionAvailable(flag(u)?),
        Id::SubscriptionIdentifierAvailable => {
            Property::SubscriptionIdentifierAvailable(flag(u)?)
        }
        Id::SharedSubscriptionAvailable => Property::SharedSubscriptionAvailable(flag(u)?),

        // Two-byte integers; two of them may not be zero.
        Id::ServerKeepAlive => Property::ServerKeepAlive(u.arbitrary()?),
        Id::TopicAliasMaximum => Property::TopicAliasMaximum(u.arbitrary()?),
        Id::ReceiveMaximum => Property::ReceiveMaximum(u.int_in_range(1..=u16::MAX)?),
        Id::TopicAlias => Property::TopicAlias(u.int_in_range(1..=u16::MAX)?),

        // Four-byte integers; the packet size may not be zero.
        Id::MessageExpiryInterval => Property::MessageExpiryInterval(u.arbitrary()?),
        Id::SessionExpiryInterval => Property::SessionExpiryInterval(u.arbitrary()?),
        Id::WillDelayInterval => Property::WillDelayInterval(u.arbitrary()?),
        Id::MaximumPacketSize => Property::MaximumPacketSize(u.int_in_range(1..=u32::MAX)?),

        // A variable-byte integer, which may not be zero either.
        Id::SubscriptionIdentifier => Property::SubscriptionIdentifier(
            u.int_in_range(1..=paho_mqtt_codec::varlen::MAX_VARLEN)?,
        ),

        // Binary data.
        Id::CorrelationData => Property::CorrelationData(blob(u, 512)?),
        Id::AuthenticationData => Property::AuthenticationData(blob(u, 512)?),

        // Strings; a response topic is a topic *name*, so no wildcards.
        Id::ResponseTopic => Property::ResponseTopic(topic_name(u)?),
        Id::ContentType => Property::ContentType(utf8(u, 512)?),
        Id::AssignedClientIdentifier => Property::AssignedClientIdentifier(utf8(u, 512)?),
        Id::AuthenticationMethod => Property::AuthenticationMethod(utf8(u, 512)?),
        Id::ResponseInformation => Property::ResponseInformation(utf8(u, 512)?),
        Id::ServerReference => Property::ServerReference(utf8(u, 512)?),
        Id::ReasonString => Property::ReasonString(utf8(u, 512)?),

        // The one pair.
        Id::UserProperty => Property::UserProperty(utf8(u, 128)?, utf8(u, 128)?),
    })
}

/// A property list valid for `ctx`: only identifiers the specification
/// allows there, with no repeated non-repeatable identifiers. Empty for
/// v3.1.1, where properties are never on the wire.
fn properties(
    u: &mut Unstructured,
    ver: MqttVersion,
    ctx: impl Into<PropertyContext>,
) -> AResult<Properties> {
    let ctx = ctx.into();
    let mut props = Properties::new();
    if ver != MqttVersion::V5 {
        return Ok(props);
    }
    let allowed: Vec<PropertyId> = ALL_IDS
        .iter()
        .copied()
        .filter(|id| id.is_allowed_in(ctx))
        .collect();
    if allowed.is_empty() {
        return Ok(props);
    }
    let n = u.int_in_range(0..=8)?;
    let mut used = [false; 64];
    for _ in 0..n {
        let id = *u.choose(&allowed)?;
        if !id.is_repeatable_in(ctx) {
            if used[id as usize] {
                continue;
            }
            used[id as usize] = true;
        }
        props.push(property(u, id)?);
    }
    // Authentication Data without an Authentication Method is a Protocol
    // Error (§3.1.2.11.10, §3.2.2.3.18, §3.15.2.2.3), so a generated packet
    // carrying the data must name the method too or it would not encode.
    if used[PropertyId::AuthenticationData as usize]
        && !used[PropertyId::AuthenticationMethod as usize]
    {
        props.push(property(u, PropertyId::AuthenticationMethod)?);
    }
    Ok(props)
}

// ---- packets ---------------------------------------------------------------

fn connect(u: &mut Unstructured, ver: MqttVersion) -> AResult<Connect> {
    let mut c = Connect::new(ver, u.arbitrary()?, utf8(u, 256)?);
    c.keep_alive = u.arbitrary()?;
    c.username = if u.arbitrary()? {
        Some(utf8(u, 256)?)
    }
    else {
        None
    };
    // v3.1.1 forbids a password without a username.
    c.password = if u.arbitrary()? && (ver == MqttVersion::V5 || c.username.is_some()) {
        Some(blob(u, 256)?)
    }
    else {
        None
    };
    if u.arbitrary()? {
        let mut will = Will::new(topic_name(u)?, blob(u, 1024)?, qos(u)?, u.arbitrary()?);
        will.properties = properties(u, ver, PropertyContext::Will)?;
        c.will = Some(will);
    }
    c.properties = properties(u, ver, PacketType::Connect)?;
    Ok(c)
}

fn connack(u: &mut Unstructured, ver: MqttVersion) -> AResult<ConnAck> {
    // v3.1.1 has only six return codes; session_present must be false on
    // a refused connection.
    let rc = match ver {
        MqttVersion::V5 => reason_code(u, PacketType::ConnAck)?,
        _ => *u.choose(&[
            ReasonCode::Success,
            ReasonCode::UnsupportedProtocolVersion,
            ReasonCode::ClientIdentifierNotValid,
            ReasonCode::ServerUnavailable,
            ReasonCode::BadUserNameOrPassword,
            ReasonCode::NotAuthorized,
        ])?,
    };
    // v3.1 CONNACK has no Session Present flag at all.
    let session_present =
        rc == ReasonCode::Success && ver != MqttVersion::V3_1 && u.arbitrary()?;
    let mut a = ConnAck::new(session_present, rc);
    a.properties = properties(u, ver, PacketType::ConnAck)?;
    Ok(a)
}

fn publish(u: &mut Unstructured, ver: MqttVersion) -> AResult<Publish> {
    let mut p = Publish::new(topic_name(u)?, blob(u, MAX_BLOB)?);
    p.qos = qos(u)?;
    p.retain = u.arbitrary()?;
    if p.qos != QoS::AtMostOnce {
        p.packet_id = Some(packet_id(u)?);
        p.dup = u.arbitrary()?;
    }
    p.properties = properties(u, ver, PacketType::Publish)?;
    Ok(p)
}

fn puback(u: &mut Unstructured, ver: MqttVersion, ty: PacketType) -> AResult<PubAck> {
    let id = packet_id(u)?;
    if ver == MqttVersion::V5 {
        let rc = reason_code(u, ty)?;
        let props = properties(u, ver, ty)?;
        Ok(PubAck::with_properties(id, rc, props))
    } else {
        Ok(PubAck::new(id))
    }
}

fn subscribe(u: &mut Unstructured, ver: MqttVersion) -> AResult<Subscribe> {
    let n = u.int_in_range(1..=6)?;
    let mut subs = Vec::with_capacity(n);
    for _ in 0..n {
        let mut s = Subscription::new(topic_filter(u)?, qos(u)?);
        if ver == MqttVersion::V5 {
            // No Local is a Protocol Error on a shared subscription.
            s.no_local = topic::split_shared(&s.topic_filter).is_none() && u.arbitrary()?;
            s.retain_as_published = u.arbitrary()?;
            s.retain_handling = *u.choose(&[
                RetainHandling::SendOnSubscribe,
                RetainHandling::SendIfNew,
                RetainHandling::DoNotSend,
            ])?;
        }
        subs.push(s);
    }
    let mut s = Subscribe::new(packet_id(u)?, subs);
    s.properties = properties(u, ver, PacketType::Subscribe)?;
    Ok(s)
}

fn suback(u: &mut Unstructured, ver: MqttVersion) -> AResult<SubAck> {
    let n = u.int_in_range(1..=6)?;
    let mut codes = Vec::with_capacity(n);
    for _ in 0..n {
        codes.push(match ver {
            MqttVersion::V5 => reason_code(u, PacketType::SubAck)?,
            _ => *u.choose(&[
                ReasonCode::GrantedQos0,
                ReasonCode::GrantedQos1,
                ReasonCode::GrantedQos2,
                ReasonCode::UnspecifiedError,
            ])?,
        });
    }
    let mut s = SubAck::new(packet_id(u)?, codes);
    s.properties = properties(u, ver, PacketType::SubAck)?;
    Ok(s)
}

fn unsubscribe(u: &mut Unstructured, ver: MqttVersion) -> AResult<Unsubscribe> {
    let n = u.int_in_range(1..=6)?;
    let mut filters = Vec::with_capacity(n);
    for _ in 0..n {
        filters.push(topic_filter(u)?);
    }
    let mut s = Unsubscribe::new(packet_id(u)?, filters);
    s.properties = properties(u, ver, PacketType::Unsubscribe)?;
    Ok(s)
}

fn unsuback(u: &mut Unstructured, ver: MqttVersion) -> AResult<UnsubAck> {
    let codes = match ver {
        MqttVersion::V5 => {
            let n = u.int_in_range(1..=6)?;
            let mut v = Vec::with_capacity(n);
            for _ in 0..n {
                v.push(reason_code(u, PacketType::UnsubAck)?);
            }
            v
        }
        _ => Vec::new(),
    };
    let id = packet_id(u)?;
    let props = properties(u, ver, PacketType::UnsubAck)?;
    Ok(UnsubAck::with_properties(id, codes, props))
}

fn disconnect(u: &mut Unstructured, ver: MqttVersion) -> AResult<Disconnect> {
    let mut d = Disconnect::default();
    if ver == MqttVersion::V5 {
        d.reason_code = reason_code(u, PacketType::Disconnect)?;
        d.properties = properties(u, ver, PacketType::Disconnect)?;
    }
    Ok(d)
}

fn auth(u: &mut Unstructured) -> AResult<Auth> {
    let rc = reason_code(u, PacketType::Auth)?;
    let mut props = properties(u, MqttVersion::V5, PacketType::Auth)?;
    // Every AUTH must name its authentication method (§3.15.2.2.2), except
    // the shorthand, `Success` with no properties at all (§3.15.2.1), which
    // is left as it is so that it is generated too.
    let shorthand = rc == ReasonCode::Success && props.is_empty();
    if !shorthand && props.get(PropertyId::AuthenticationMethod).is_none() {
        props.push(property(u, PropertyId::AuthenticationMethod)?);
    }
    Ok(Auth::new(rc, props))
}

fn packet(u: &mut Unstructured, ver: MqttVersion) -> AResult<Packet> {
    let n_types = if ver == MqttVersion::V5 { 15 } else { 14 };
    Ok(match u.int_in_range(0..=n_types - 1)? {
        0 => Packet::Connect(Box::new(connect(u, ver)?)),
        1 => Packet::ConnAck(connack(u, ver)?),
        2 => Packet::Publish(publish(u, ver)?),
        3 => Packet::PubAck(puback(u, ver, PacketType::PubAck)?),
        4 => Packet::PubRec(puback(u, ver, PacketType::PubRec)?),
        5 => Packet::PubRel(puback(u, ver, PacketType::PubRel)?),
        6 => Packet::PubComp(puback(u, ver, PacketType::PubComp)?),
        7 => Packet::Subscribe(subscribe(u, ver)?),
        8 => Packet::SubAck(suback(u, ver)?),
        9 => Packet::Unsubscribe(unsubscribe(u, ver)?),
        10 => Packet::UnsubAck(unsuback(u, ver)?),
        11 => Packet::PingReq,
        12 => Packet::PingResp,
        13 => Packet::Disconnect(disconnect(u, ver)?),
        _ => Packet::Auth(auth(u)?),
    })
}

// ---- the target ------------------------------------------------------------

fuzz_target!(|data: &[u8]| {
    let mut u = Unstructured::new(data);
    let Ok(ver) = version(&mut u)
    else {
        return;
    };
    let Ok(pkt) = packet(&mut u, ver)
    else {
        return;
    };

    // encode
    let mut wire = BytesMut::new();
    pkt.encode(&mut wire, ver)
        .unwrap_or_else(|e| panic!("valid packet failed to encode: {e}\n{pkt:#?}"));
    assert_eq!(
        wire.len(),
        pkt.encoded_size(ver).unwrap(),
        "encoded_size disagrees with encode\n{pkt:#?}"
    );

    // encode_to_bytes
    let via_bytes = pkt.encode_to_bytes(ver).unwrap();
    assert_eq!(
        &via_bytes[..],
        &wire[..],
        "encode_to_bytes differs from encode"
    );

    // encode_split: header + payload must equal encode
    let mut head = BytesMut::new();
    let tail = pkt.encode_split(&mut head, ver).unwrap();
    let mut joined = head.clone();
    if let Some(p) = &tail {
        joined.extend_from_slice(p);
    }
    assert_eq!(&joined[..], &wire[..], "encode_split differs from encode");
    if let Packet::Publish(p) = &pkt {
        assert_eq!(tail.is_some(), !p.payload.is_empty());
    }
    else {
        assert!(tail.is_none());
    }

    // frame + decode: must consume exactly the encoded bytes and give the
    // same packet back
    let raw = RawPacket::decode(&mut wire)
        .expect("framing failed on valid encoding")
        .expect("encoding incomplete");
    assert!(
        wire.is_empty(),
        "framing left {} trailing bytes",
        wire.len()
    );
    let back = Packet::from_raw(raw, ver)
        .unwrap_or_else(|e| panic!("valid encoding failed to decode: {e}\n{pkt:#?}"));
    assert_eq!(back, pkt, "packet changed across a round trip");
});
