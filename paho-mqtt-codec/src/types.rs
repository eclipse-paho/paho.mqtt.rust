// paho-mqtt-codec/src/types.rs
//
// This file is part of the Eclipse Paho MQTT Rust Codec library.

/*******************************************************************************
 * Copyright (c) 2019-2026 Frank Pagliughi <fpagliughi@mindspring.com>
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

//! MQTT support types.
//!
//! Each concept is an enum ([`MqttVersion`], [`QoS`]). `QoS` also has a few
//! named constants of the same type (`QoS0`, `QoS1`, `QoS2`) as a second
//! spelling. The constants exist for compatibility with the Paho MQTT Rust
//! client's earlier v1 API, whose values came from the Paho C library.
//! New code should typically prefer the enum variants for safety.

use crate::error::Error;
use core::fmt;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// Supported MQTT protocol versions.
///
/// The discriminant is the protocol-level byte sent in CONNECT. Versions
/// order chronologically, so `ver < MqttVersion::V5` selects both v3 variants.
///
/// MQTT v3.1 differs from v3.1.1 only in the CONNECT packet — protocol name
/// `MQIsdp` and level 3 instead of `MQTT` and level 4 — and in having no
/// Session Present flag in CONNACK. Every other packet is identical on the
/// wire, so the two are handled alike everywhere else.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[repr(u8)]
pub enum MqttVersion {
    /// Version 3.1 (protocol byte 3, protocol name `MQIsdp`).
    V3_1 = 3,
    /// Version 3.1.1 (protocol byte 4).
    V3_1_1 = 4,
    /// Version 5 (protocol byte 5).
    #[default]
    V5 = 5,
}

impl MqttVersion {
    /// The latest v3 revision, v3.1.1.
    /// Clients should typically use this for v3 connections.
    pub const V3: MqttVersion = Self::V3_1_1;

    /// The protocol name carried in CONNECT for this version.
    pub fn protocol_name(self) -> &'static str {
        match self {
            Self::V3_1 => "MQIsdp",
            Self::V3_1_1 | Self::V5 => "MQTT",
        }
    }

    /// Returns `true` for the MQTT v5 protocol, which adds properties and
    /// reason codes to most packets.
    pub fn is_v5(self) -> bool {
        self == Self::V5
    }
}

impl TryFrom<u8> for MqttVersion {
    type Error = Error;

    /// Converts a protocol-level byte into a version.
    ///
    /// Returns [`Error::UnsupportedProtocolVersion`] for anything other than
    /// 3 (v3.1), 4 (v3.1.1), or 5 (v5).
    fn try_from(ver: u8) -> Result<Self, Error> {
        match ver {
            3 => Ok(Self::V3_1),
            4 => Ok(Self::V3_1_1),
            5 => Ok(Self::V5),
            _ => Err(Error::UnsupportedProtocolVersion),
        }
    }
}

impl fmt::Display for MqttVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::V3_1 => f.write_str("v3.1"),
            Self::V3_1_1 => f.write_str("v3.1.1"),
            Self::V5 => f.write_str("v5"),
        }
    }
}

/// Supported Quality of Service levels.
///
/// The [`AtMostOnce`](Self::AtMostOnce), [`AtLeastOnce`](Self::AtLeastOnce),
/// and [`ExactlyOnce`](Self::ExactlyOnce) associated constants are a second
/// spelling of the three variants, for application that prefer them.
///
/// With the `serde` feature, a value serializes under the variant name:
/// `"QoS0"`, `"QoS1"`, `"QoS2"`. It deserializes from more than that, so
/// that data written by other MQTT libraries and tools reads too. A
/// human-readable format such as JSON, TOML, or YAML may give the variant
/// name, the word form (`"AtMostOnce"`, `"AtLeastOnce"`, `"ExactlyOnce"`),
/// or the QoS as an integer, `0`, `1`, or `2`. A compact format such as
/// bincode or postcard reads the variant as written, by its index, which is
/// the QoS level.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[repr(u8)]
pub enum QoS {
    /// At most once (fire and forget).
    #[default]
    QoS0 = 0,
    /// At least once (acknowledged delivery).
    QoS1 = 1,
    /// Exactly once (assured delivery).
    QoS2 = 2,
}

/// The names a `QoS` deserializes from: the variants, then the word forms.
#[cfg(feature = "serde")]
const QOS_NAMES: &[&str] = &[
    "QoS0",
    "QoS1",
    "QoS2",
    "AtMostOnce",
    "AtLeastOnce",
    "ExactlyOnce",
];

/// Reads a `QoS` from a name or an integer, whichever the format offers.
#[cfg(feature = "serde")]
struct QoSVisitor;

#[cfg(feature = "serde")]
impl<'de> serde::de::Visitor<'de> for QoSVisitor {
    type Value = QoS;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a QoS: 0, 1, or 2, or a name such as \"QoS1\" or \"AtLeastOnce\"")
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<QoS, E> {
        u8::try_from(v)
            .ok()
            .and_then(|v| QoS::try_from(v).ok())
            .ok_or_else(|| E::invalid_value(serde::de::Unexpected::Unsigned(v), &self))
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<QoS, E> {
        u64::try_from(v)
            .map_err(|_| E::invalid_value(serde::de::Unexpected::Signed(v), &self))
            .and_then(|v| self.visit_u64(v))
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<QoS, E> {
        match v {
            "QoS0" | "AtMostOnce" => Ok(QoS::QoS0),
            "QoS1" | "AtLeastOnce" => Ok(QoS::QoS1),
            "QoS2" | "ExactlyOnce" => Ok(QoS::QoS2),
            _ => Err(E::unknown_variant(v, QOS_NAMES)),
        }
    }

    fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<QoS, E> {
        match core::str::from_utf8(v) {
            Ok(s) => self.visit_str(s),
            Err(_) => Err(E::invalid_value(serde::de::Unexpected::Bytes(v), &self)),
        }
    }

    fn visit_enum<A: serde::de::EnumAccess<'de>>(self, data: A) -> Result<QoS, A::Error> {
        use serde::de::VariantAccess;
        let (QoSVariant(qos), variant) = data.variant()?;
        variant.unit_variant()?;
        Ok(qos)
    }
}

/// A variant identifier: a name, or an index, which for `QoS` is the level.
#[cfg(feature = "serde")]
struct QoSVariant(QoS);

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for QoSVariant {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_identifier(QoSVisitor).map(QoSVariant)
    }
}

/// Written by hand so that a human-readable format may also give an integer,
/// which a derived implementation can't accept alongside the names. A
/// compact format can't say what comes next, so it is read as the derived
/// implementation would, as an enum variant.
#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for QoS {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if d.is_human_readable() {
            d.deserialize_any(QoSVisitor)
        } else {
            d.deserialize_enum("QoS", &QOS_NAMES[..3], QoSVisitor)
        }
    }
}

impl QoS {
    /// At most once (fire and forget). Same as [`QoS::QoS0`].
    #[allow(non_upper_case_globals)]
    pub const AtMostOnce: QoS = QoS::QoS0;
    /// At least once (acknowledged delivery). Same as [`QoS::QoS1`].
    #[allow(non_upper_case_globals)]
    pub const AtLeastOnce: QoS = QoS::QoS1;
    /// Exactly once (assured delivery). Same as [`QoS::QoS2`].
    #[allow(non_upper_case_globals)]
    pub const ExactlyOnce: QoS = QoS::QoS2;
}

/// Quality of Service Zero: At most once.
#[allow(non_upper_case_globals)]
pub const QoS0: QoS = QoS::QoS0;

/// Quality of Service One: At least once.
#[allow(non_upper_case_globals)]
pub const QoS1: QoS = QoS::QoS1;

/// Quality of Service Two: Exactly once.
#[allow(non_upper_case_globals)]
pub const QoS2: QoS = QoS::QoS2;

impl fmt::Display for QoS {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", *self as u8)
    }
}

impl TryFrom<u8> for QoS {
    type Error = Error;

    /// Returns [`Error::BadQoS`] for any value other than 0, 1, or 2.
    fn try_from(qos: u8) -> Result<Self, Error> {
        use QoS::*;
        match qos {
            0 => Ok(QoS0),
            1 => Ok(QoS1),
            2 => Ok(QoS2),
            _ => Err(Error::BadQoS),
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::ToString;

    #[test]
    fn test_mqtt_version_display() {
        assert_eq!(MqttVersion::V3_1.to_string(), "v3.1");
        assert_eq!(MqttVersion::V3_1_1.to_string(), "v3.1.1");
        assert_eq!(MqttVersion::V3.to_string(), "v3.1.1");
        assert_eq!(MqttVersion::V5.to_string(), "v5");
    }

    #[test]
    fn test_mqtt_version_try_from_u8() {
        assert_eq!(MqttVersion::try_from(3_u8), Ok(MqttVersion::V3_1));
        assert_eq!(MqttVersion::try_from(4_u8), Ok(MqttVersion::V3_1_1));
        assert_eq!(MqttVersion::try_from(5_u8), Ok(MqttVersion::V5));
        for bad in [0_u8, 2, 6, 99, 255] {
            assert_eq!(
                MqttVersion::try_from(bad),
                Err(Error::UnsupportedProtocolVersion),
                "{bad}"
            );
        }
    }

    #[test]
    fn test_mqtt_version_values() {
        assert_eq!(MqttVersion::V3_1 as u8, 3);
        assert_eq!(MqttVersion::V3_1_1 as u8, 4);
        assert_eq!(MqttVersion::V5 as u8, 5);
        assert_eq!(MqttVersion::V3, MqttVersion::V3_1_1);
        assert_eq!(MqttVersion::default(), MqttVersion::V5);
    }

    #[test]
    fn test_mqtt_version_ordering_and_helpers() {
        assert!(MqttVersion::V3_1 < MqttVersion::V3_1_1);
        assert!(MqttVersion::V3_1_1 < MqttVersion::V5);
        assert_eq!(MqttVersion::V3_1.protocol_name(), "MQIsdp");
        assert_eq!(MqttVersion::V3_1_1.protocol_name(), "MQTT");
        assert_eq!(MqttVersion::V5.protocol_name(), "MQTT");
        assert!(!MqttVersion::V3_1.is_v5());
        assert!(MqttVersion::V5.is_v5());
    }

    #[test]
    fn test_qos_display() {
        assert_eq!(QoS::AtMostOnce.to_string(), "0");
        assert_eq!(QoS::AtLeastOnce.to_string(), "1");
        assert_eq!(QoS::ExactlyOnce.to_string(), "2");
    }

    #[test]
    fn test_qos_try_from_u8() {
        assert_eq!(QoS::try_from(0_u8), Ok(QoS::AtMostOnce));
        assert_eq!(QoS::try_from(1_u8), Ok(QoS::AtLeastOnce));
        assert_eq!(QoS::try_from(2_u8), Ok(QoS::ExactlyOnce));
        assert_eq!(QoS::try_from(3_u8), Err(Error::BadQoS));
    }

    #[test]
    fn test_qos_constants() {
        assert_eq!(QoS0, QoS::AtMostOnce);
        assert_eq!(QoS1, QoS::AtLeastOnce);
        assert_eq!(QoS2, QoS::ExactlyOnce);
        assert_eq!(QoS1, QoS::QoS1);
    }

    // ---- serde representation ----

    /// A value serializes under its variant name, not the word form.
    #[test]
    #[cfg(feature = "serde")]
    fn test_qos_serializes_as_the_variant_name() {
        for (qos, json) in [
            (QoS::QoS0, "\"QoS0\""),
            (QoS::QoS1, "\"QoS1\""),
            (QoS::QoS2, "\"QoS2\""),
        ] {
            assert_eq!(serde_json::to_string(&qos).unwrap(), json);
        }
        // The constants are the same values, so they serialize the same way.
        assert_eq!(
            serde_json::to_string(&QoS::AtLeastOnce).unwrap(),
            "\"QoS1\""
        );
    }

    /// Both spellings deserialize, so data that names the QoS the other way
    /// still reads.
    #[test]
    #[cfg(feature = "serde")]
    fn test_qos_deserializes_from_either_spelling() {
        for (json, qos) in [
            ("\"QoS0\"", QoS::QoS0),
            ("\"QoS1\"", QoS::QoS1),
            ("\"QoS2\"", QoS::QoS2),
            ("\"AtMostOnce\"", QoS::QoS0),
            ("\"AtLeastOnce\"", QoS::QoS1),
            ("\"ExactlyOnce\"", QoS::QoS2),
        ] {
            assert_eq!(serde_json::from_str::<QoS>(json).unwrap(), qos, "{json}");
        }
        assert!(serde_json::from_str::<QoS>("\"AtSomePoint\"").is_err());
    }

    /// A human-readable format may give the QoS as an integer; anything
    /// but 0, 1, or 2, or a value of another type, is refused.
    #[test]
    #[cfg(feature = "serde")]
    fn test_qos_deserializes_from_an_integer() {
        for (json, qos) in [("0", QoS::QoS0), ("1", QoS::QoS1), ("2", QoS::QoS2)] {
            assert_eq!(serde_json::from_str::<QoS>(json).unwrap(), qos, "{json}");
        }
        for json in ["3", "-1", "256", "1.0", "true", "null", "\"1\""] {
            assert!(serde_json::from_str::<QoS>(json).is_err(), "{json}");
        }

        // In a struct, as a configuration file would give it.
        #[derive(serde::Deserialize)]
        struct Sub {
            qos: QoS,
        }
        let sub: Sub = serde_json::from_str(r#"{"qos": 2}"#).unwrap();
        assert_eq!(sub.qos, QoS::QoS2);
    }

    /// A compact format (CBOR here, which serde treats as not
    /// human-readable) reads the variant as written, and a name by either
    /// spelling. Whether it also takes an integer is up to the format's own
    /// handling of enums: CBOR's doesn't.
    #[test]
    #[cfg(feature = "serde")]
    fn test_qos_in_a_compact_format() {
        use alloc::vec::Vec;

        fn cbor<T: Serialize>(v: &T) -> Vec<u8> {
            let mut buf = Vec::new();
            ciborium::into_writer(v, &mut buf).unwrap();
            buf
        }
        for qos in [QoS::QoS0, QoS::QoS1, QoS::QoS2] {
            let buf = cbor(&qos);
            assert_eq!(ciborium::from_reader::<QoS, _>(&buf[..]).unwrap(), qos);
        }
        for (name, qos) in [("AtMostOnce", QoS::QoS0), ("ExactlyOnce", QoS::QoS2)] {
            let buf = cbor(&name);
            assert_eq!(ciborium::from_reader::<QoS, _>(&buf[..]).unwrap(), qos);
        }
        let buf = cbor(&"QoS3");
        assert!(ciborium::from_reader::<QoS, _>(&buf[..]).is_err());
    }

    #[test]
    #[cfg(feature = "serde")]
    fn test_qos_round_trips_through_serde() {
        for qos in [QoS::QoS0, QoS::QoS1, QoS::QoS2] {
            let json = serde_json::to_string(&qos).unwrap();
            assert_eq!(serde_json::from_str::<QoS>(&json).unwrap(), qos);
        }
    }
}
