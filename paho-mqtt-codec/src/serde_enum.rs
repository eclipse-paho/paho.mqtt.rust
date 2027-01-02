// paho-mqtt-codec/src/serde_enum.rs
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

//! Deserialization for the enums that name a wire value: [`QoS`],
//! [`ReasonCode`], and [`MqttVersion`].
//!
//! Each serializes, by derive, under its variant name. It deserializes from
//! more than that, so that data written by other MQTT libraries and tools
//! reads too: in a human-readable format (JSON, TOML, YAML), the variant
//! name, an alias the type defines, or the value as the protocol writes it —
//! the QoS level, the reason-code byte, the protocol level. A compact format
//! (bincode, postcard, CBOR) can't say what comes next, so there the value is
//! read as the derived code would read it, as an enum variant.
//!
//! The two kinds of integer must not be confused. As a value, an integer is
//! the wire value: `135` is `NotAuthorized`. As a variant identifier, which
//! is how a compact format writes a unit variant, it is the variant's
//! position in the enum: `ReasonCode` variant 3 is
//! `DisconnectWithWillMessage`, whose wire value is 4. Only for `QoS` do the
//! two agree.
//!
//! [`QoS`]: crate::QoS
//! [`ReasonCode`]: crate::ReasonCode
//! [`MqttVersion`]: crate::MqttVersion

use core::{fmt, marker::PhantomData};
use serde::de::{self, Deserializer, EnumAccess, Unexpected, VariantAccess, Visitor};

/// An enum whose values the protocol writes as integers.
pub(crate) trait WireEnum: Sized + Copy + 'static {
    /// The type's name, as the derived code gives it to `deserialize_enum`.
    const NAME: &'static str;
    /// The variants, in declaration order, which is how a compact format
    /// numbers them.
    const VARIANTS: &'static [Self];
    /// The variant names, in the same order, as `Serialize` writes them.
    const VARIANT_NAMES: &'static [&'static str];
    /// The names listed in an "unknown variant" error: the variant names,
    /// and any alias worth mentioning.
    const ACCEPTED_NAMES: &'static [&'static str] = Self::VARIANT_NAMES;
    /// What a value should look like, for an error message.
    const EXPECTING: &'static str;

    /// The value the protocol writes as `v`, if there is one.
    fn from_wire(v: u64) -> Option<Self>;

    /// The value for a name other than a variant name, if it is one.
    fn from_alias(_name: &str) -> Option<Self> {
        None
    }

    /// The value for a variant name or an alias.
    fn from_name(name: &str) -> Option<Self> {
        Self::VARIANT_NAMES
            .iter()
            .position(|&n| n == name)
            .map(|i| Self::VARIANTS[i])
            .or_else(|| Self::from_alias(name))
    }
}

/// Deserializes a [`WireEnum`]: see the module documentation.
pub(crate) fn deserialize<'de, T, D>(d: D) -> Result<T, D::Error>
where
    T: WireEnum,
    D: Deserializer<'de>,
{
    if d.is_human_readable() {
        d.deserialize_any(ValueVisitor(PhantomData))
    } else {
        d.deserialize_enum(T::NAME, T::VARIANT_NAMES, ValueVisitor(PhantomData))
    }
}

fn unknown_name<T: WireEnum, E: de::Error>(name: &str) -> E {
    E::unknown_variant(name, T::ACCEPTED_NAMES)
}

/// Reads a value: an integer is the wire value.
struct ValueVisitor<T>(PhantomData<T>);

impl<'de, T: WireEnum> Visitor<'de> for ValueVisitor<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(T::EXPECTING)
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<T, E> {
        T::from_wire(v).ok_or_else(|| E::invalid_value(Unexpected::Unsigned(v), &self))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<T, E> {
        u64::try_from(v)
            .map_err(|_| E::invalid_value(Unexpected::Signed(v), &self))
            .and_then(|v| self.visit_u64(v))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<T, E> {
        T::from_name(v).ok_or_else(|| unknown_name::<T, E>(v))
    }

    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<T, E> {
        match core::str::from_utf8(v) {
            Ok(s) => self.visit_str(s),
            Err(_) => Err(E::invalid_value(Unexpected::Bytes(v), &self)),
        }
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<T, A::Error> {
        let (Variant(value), variant) = data.variant::<Variant<T>>()?;
        variant.unit_variant()?;
        Ok(value)
    }
}

/// A variant identifier: a name, or the variant's position in the enum.
struct Variant<T>(T);

impl<'de, T: WireEnum> de::Deserialize<'de> for Variant<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_identifier(IdentVisitor(PhantomData))
            .map(Variant)
    }
}

/// Reads a variant identifier: an integer is a position, not a wire value.
struct IdentVisitor<T>(PhantomData<T>);

impl<'de, T: WireEnum> Visitor<'de> for IdentVisitor<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a variant of {}", T::NAME)
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<T, E> {
        usize::try_from(v)
            .ok()
            .and_then(|i| T::VARIANTS.get(i).copied())
            .ok_or_else(|| E::invalid_value(Unexpected::Unsigned(v), &self))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<T, E> {
        T::from_name(v).ok_or_else(|| unknown_name::<T, E>(v))
    }

    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<T, E> {
        match core::str::from_utf8(v) {
            Ok(s) => self.visit_str(s),
            Err(_) => Err(E::invalid_value(Unexpected::Bytes(v), &self)),
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MqttVersion, QoS, ReasonCode};
    use alloc::{format, vec::Vec};
    use serde::de::{DeserializeOwned, value};

    /// A stand-in for a compact format such as bincode, which writes a unit
    /// variant as its position in the enum and can't say what comes next.
    struct ByIndex(u32);

    impl<'de> Deserializer<'de> for ByIndex {
        type Error = value::Error;

        fn is_human_readable(&self) -> bool {
            false
        }

        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("not a self-describing format"))
        }

        fn deserialize_enum<V: Visitor<'de>>(
            self,
            _name: &'static str,
            _variants: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            visitor.visit_enum(value::U32Deserializer::<value::Error>::new(self.0))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map struct identifier ignored_any
        }
    }

    fn by_index<T: DeserializeOwned>(i: u32) -> Result<T, value::Error> {
        T::deserialize(ByIndex(i))
    }

    fn json<T: DeserializeOwned>(s: &str) -> Result<T, serde_json::Error> {
        serde_json::from_str(s)
    }

    fn cbor<T: serde::Serialize + DeserializeOwned>(v: &T) -> T {
        let mut buf = Vec::new();
        ciborium::into_writer(v, &mut buf).unwrap();
        ciborium::from_reader(&buf[..]).unwrap()
    }

    /// In a compact format an integer is the variant's position, which for
    /// `ReasonCode` and `MqttVersion` is not the wire value.
    #[test]
    fn test_compact_reads_the_variant_position() {
        for (i, &v) in ReasonCode::VARIANTS.iter().enumerate() {
            assert_eq!(by_index::<ReasonCode>(i as u32).unwrap(), v);
        }
        assert_eq!(
            by_index::<ReasonCode>(3).unwrap(),
            ReasonCode::DisconnectWithWillMessage,
            "position 3, wire value 4"
        );
        assert!(by_index::<ReasonCode>(ReasonCode::VARIANTS.len() as u32).is_err());

        assert_eq!(by_index::<MqttVersion>(0).unwrap(), MqttVersion::V3_1);
        assert_eq!(by_index::<MqttVersion>(1).unwrap(), MqttVersion::V3_1_1);
        assert_eq!(by_index::<MqttVersion>(2).unwrap(), MqttVersion::V5);
        assert!(by_index::<MqttVersion>(3).is_err());

        for (i, qos) in [QoS::QoS0, QoS::QoS1, QoS::QoS2].into_iter().enumerate() {
            assert_eq!(by_index::<QoS>(i as u32).unwrap(), qos);
        }
        assert!(by_index::<QoS>(3).is_err());
    }

    /// The variant lists are in declaration order, as serde numbers them,
    /// and the names are what `Serialize` writes.
    #[test]
    fn test_variant_names_are_the_serialized_names() {
        fn check<T: WireEnum + serde::Serialize>() {
            assert_eq!(T::VARIANTS.len(), T::VARIANT_NAMES.len());
            for (v, name) in T::VARIANTS.iter().zip(T::VARIANT_NAMES) {
                assert_eq!(serde_json::to_string(v).unwrap(), format!("\"{name}\""));
            }
        }
        check::<QoS>();
        check::<ReasonCode>();
        check::<MqttVersion>();
        assert_eq!(ReasonCode::VARIANTS.len(), 43);
    }

    #[test]
    fn test_reason_code_from_json() {
        assert_eq!(
            json::<ReasonCode>("135").unwrap(),
            ReasonCode::NotAuthorized
        );
        assert_eq!(
            json::<ReasonCode>("\"NotAuthorized\"").unwrap(),
            ReasonCode::NotAuthorized
        );
        assert_eq!(
            json::<ReasonCode>("\"NormalDisconnection\"").unwrap(),
            ReasonCode::Success
        );
        assert_eq!(
            json::<ReasonCode>("\"GrantedQos0\"").unwrap(),
            ReasonCode::Success
        );
        // Every byte reads exactly when the specification defines it.
        for b in 0..=u8::MAX {
            assert_eq!(
                json::<ReasonCode>(&format!("{b}")).ok(),
                ReasonCode::try_from(b).ok(),
                "{b:#04x}"
            );
        }
        for bad in ["256", "-1", "1.0", "true", "null", "\"135\"", "\"Nope\""] {
            assert!(json::<ReasonCode>(bad).is_err(), "{bad}");
        }
        // It still writes the name.
        assert_eq!(
            serde_json::to_string(&ReasonCode::NotAuthorized).unwrap(),
            "\"NotAuthorized\""
        );
    }

    #[test]
    fn test_mqtt_version_from_json() {
        assert_eq!(json::<MqttVersion>("3").unwrap(), MqttVersion::V3_1);
        assert_eq!(json::<MqttVersion>("4").unwrap(), MqttVersion::V3_1_1);
        assert_eq!(json::<MqttVersion>("5").unwrap(), MqttVersion::V5);
        assert_eq!(
            json::<MqttVersion>("\"V3_1_1\"").unwrap(),
            MqttVersion::V3_1_1
        );
        for bad in ["0", "2", "6", "-4", "\"4\"", "\"v5\"", "null"] {
            assert!(json::<MqttVersion>(bad).is_err(), "{bad}");
        }
        assert_eq!(
            serde_json::to_string(&MqttVersion::V3_1_1).unwrap(),
            "\"V3_1_1\""
        );
    }

    /// As a config file or another library would write them.
    #[test]
    fn test_integers_in_a_struct() {
        #[derive(serde::Deserialize)]
        struct Conf {
            version: MqttVersion,
            reason: ReasonCode,
            qos: QoS,
        }
        let c: Conf = json(r#"{"version": 4, "reason": 151, "qos": 1}"#).unwrap();
        assert_eq!(c.version, MqttVersion::V3_1_1);
        assert_eq!(c.reason, ReasonCode::QuotaExceeded);
        assert_eq!(c.qos, QoS::QoS1);
    }

    /// CBOR writes a unit variant by name, so every value round-trips.
    #[test]
    fn test_cbor_round_trip() {
        for &v in ReasonCode::VARIANTS {
            assert_eq!(cbor(&v), v);
        }
        for &v in MqttVersion::VARIANTS {
            assert_eq!(cbor(&v), v);
        }
    }
}
