# Using MQTT v5 Properties

MQTT v5 lets most packets carry metadata beyond the payload. In other protocols, these are headers, but MQTT calls these values *properties*: typed values, each named by a one-byte identifier, that extend the packet without changing its fixed layout. A PUBLISH can carry a content type, a response topic, and a message expiry interval; a CONNACK tells the client the server's limits; any packet that takes properties can carry user properties, the key/value pairs an application defines for itself. The specification introduces them in [§2.2.2, Properties](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901027), and lists every property, with the packets that may carry it, in Table 2-4 of §2.2.2.2.

This guide covers the types in `paho_mqtt_codec` that represent them:

| Type | What it is |
|---|---|
| `Property` | A single property: an enum with a variant per identifier, carrying the value that identifier calls for, such as `Property::ContentType(String)` or `Property::TopicAlias(u16)` |
| `PropertyId` | Just the identifier, without a value, like: `PropertyId::ContentType`. The _ID_ can be used used to search a collection |
| `PropertyType` | The wire type of an identifier's value: `Byte`, `U16`, `U32`, `VarInt`, `Binary`, `String`, or `StringPair` |
| `Properties` | An ordered collection of `Property` values, as carried by one packet |
| `PropertiesBuilder` | Builds a `Properties` collection one setter at a time |
| `PropertyContext` | Where a set of properties appears (a packet type, or a CONNECT's Will), for checking which properties are allowed there |

Properties exist only in MQTT v5. On a v3.x connection nothing is decoded and an empty collection encodes to nothing. Encoding a non-empty collection for v3 is, however, an error rather than a silent drop.

The Paho MQTT client, `paho-mqtt`, re-exports all of these types, so everything here applies to it as well. It also adds a `properties![]` macro, described [below](#the-properties-macro-in-paho-mqtt).

## `Property` and `PropertyId`

Each property is represented by a single-byte identifier followed by its value. Each identifier has one fixed wire type, so `Property` carries its value in the variant, typed to match:

```rust
use paho_mqtt_codec::{Property, PropertyId, PropertyType};

let alias = Property::TopicAlias(7);                       // u16
let expiry = Property::MessageExpiryInterval(3600);        // u32, seconds
let ctype = Property::ContentType("application/json".into()); // String
let corr = Property::CorrelationData(vec![1, 2, 3].into()); // bytes::Bytes
let user = Property::UserProperty("trace-id".into(), "abc123".into()); // a pair

// Every property knows its identifier, and every identifier its wire type.
assert_eq!(alias.property_id(), PropertyId::TopicAlias);
assert_eq!(ctype.value_type(), PropertyType::String);
assert_eq!(PropertyId::SubscriptionIdentifier.value_type(), PropertyType::VarInt);
# let _ = (expiry, corr, user);
```

Because the value's type is part of the variant, a value of the wrong type for its identifier doesn't compile: `Property::TopicAlias("seven".into())` is a type error, not a failure at run time.

A `PropertyId` is converted from its byte representation with `TryFrom<u8>`, and back with `as u8`. A byte that isn't an MQTT v5 property identifier is an error:

```rust
use paho_mqtt_codec::PropertyId;

assert_eq!(PropertyId::try_from(0x23).unwrap(), PropertyId::TopicAlias);
assert_eq!(PropertyId::ContentType as u8, 0x03);
assert!(PropertyId::try_from(0x04).is_err());
```

`PropertyId` also answers questions the specification settles per identifier:

```rust
use paho_mqtt_codec::{PacketType, PropertyContext, PropertyId};

// Only User Property and Subscription Identifier may appear more than once,
// and a Subscription Identifier repeats only in a PUBLISH.
assert!(PropertyId::UserProperty.is_repeatable());
assert!(!PropertyId::ContentType.is_repeatable());
assert!(PropertyId::SubscriptionIdentifier.is_repeatable_in(PacketType::Publish));
assert!(!PropertyId::SubscriptionIdentifier.is_repeatable_in(PacketType::Subscribe));

// Which packets may carry it (MQTT v5 §2.2.2.2, Table 2-4).
assert!(PropertyId::TopicAlias.is_allowed_in(PacketType::Publish));
assert!(!PropertyId::TopicAlias.is_allowed_in(PacketType::Connect));
assert!(PropertyId::WillDelayInterval.is_allowed_in(PropertyContext::Will));
```

## Creating a `Properties` Collection

There are several ways to build a collection. They all produce the same thing, so choose whichever reads best where you use it.

### With the Builder

`Properties::builder()` (or `PropertiesBuilder::new()`) has a setter per property, named after it and taking the Rust type its value calls for. The yes/no properties take a `bool`. `finalize()` returns the collection.

```rust
use paho_mqtt_codec::Properties;

let props = Properties::builder()
    .message_expiry_interval(3600)
    .content_type("application/json")
    .response_topic("replies/client-42")
    .correlation_data(&b"req-0001"[..])
    .user("trace-id", "abc123")
    .user("tenant", "acme")
    .finalize();

assert_eq!(props.len(), 6);
```

The builder also takes an already-built `Property`, which is how to add one whose identifier is held in a variable rather than written in the source, and a `Duration` for the session expiry:

```rust
use paho_mqtt_codec::{Properties, Property};
use std::time::Duration;

let extra = Property::ReasonString("shutting down".into());

let props = Properties::builder()
    .session_expiry(Duration::from_secs(24 * 60 * 60))
    .property(extra)
    .finalize();

assert_eq!(props.get_session_expiry_interval(), Some(86_400));
```

A `PropertiesBuilder` also converts into `Properties` with `From`, so it can be passed directly wherever a function takes `impl Into<Properties>`, without calling `finalize()`.

### One Property at a Time

Start with `Properties::new()` and add to it. Each property has a typed setter named `push_` plus the property's name, and user properties have `push_user`:

```rust
use paho_mqtt_codec::Properties;

let mut props = Properties::new();
props.push_topic_alias(7);
props.push_content_type("text/plain");
props.push_payload_format_indicator(1); // 1 = UTF-8 text
props.push_retain_available(true);       // the yes/no ones take a bool
props.push_user("trace-id", "abc123");

assert_eq!(props.len(), 5);
```

`push(Property)` adds any property:

```rust
use paho_mqtt_codec::{Properties, Property};

let mut props = Properties::new();
props.push(Property::ResponseTopic("replies/client-42".into()));
props.push(Property::UserProperty("tenant".into(), "acme".into()));
```

### From a `Vec`, an Array, a Slice, or an Iterator

A `Properties` collection can be convert from a `Vec`, an array, or a slice of `Property` values, and can be collected from an iterator. (Note that the slice and a borrowed array are cloned). Properties can also be extended from an iterator:

```rust
use paho_mqtt_codec::{Properties, Property};

let from_array: Properties = [
    Property::MessageExpiryInterval(60),
    Property::ContentType("application/json".into()),
]
.into();

let from_vec = Properties::from(vec![Property::TopicAlias(3)]);

let collected: Properties = ["a", "b", "c"]
    .iter()
    .map(|k| Property::UserProperty(k.to_string(), "1".into()))
    .collect();

let mut props = from_array;
props.extend(from_vec);
assert_eq!(props.len(), 3);
assert_eq!(collected.len(), 3);
```

### Time Intervals as a `Duration`

The four properties that hold a number of seconds also have setters that take a `std::time::Duration` (`core::time::Duration` in a `no_std` build), and getters that return one:

| Property | Setter | Getter | Integer type |
|---|---|---|---|
| Message Expiry Interval | `try_push_message_expiry` | `get_message_expiry` | `u32` |
| Session Expiry Interval | `try_push_session_expiry` | `get_session_expiry` | `u32` |
| Will Delay Interval | `try_push_will_delay` | `get_will_delay` | `u32` |
| Server Keep Alive | `try_push_server_keep_alive` | `get_server_keep_alive_duration` | `u16` |

The properties carry whole seconds, so a fractional second is rounded up, and an interval is never shortened: 1.5 s is sent as 2, and 1 ns as 1 — never 0. These setters can fail, as `try_push` does, and add nothing when they do: when the property is already in the collection, or when the duration has too many seconds for the property's integer type. The exception is Session Expiry, where a duration over `u32::MAX` seconds is sent as `u32::MAX`, which the specification defines as a session that never expires.

```rust
use paho_mqtt_codec::Properties;
use std::time::Duration;

let mut props = Properties::new();
props.try_push_message_expiry(Duration::from_millis(1500)).unwrap();
assert_eq!(props.get_message_expiry_interval(), Some(2));
assert_eq!(props.get_message_expiry(), Some(Duration::from_secs(2)));

// A second Message Expiry Interval is refused, and nothing is added.
assert!(props.try_push_message_expiry(Duration::from_secs(10)).is_err());

// Server Keep Alive is a u16: more than 65535 seconds doesn't fit.
assert!(props.try_push_server_keep_alive(Duration::from_secs(70_000)).is_err());
```

## Validation: `push` and `try_push`

A collection checks each property as it's added, for the two rules that don't depend on which packet carries it:

- the value must be in range for its identifier. A Topic Alias of 0 isn't allowed, for example, and a Payload Format Indicator must be 0 or 1;
- an identifier that may not repeat must not appear twice.

The two ways of adding a property differ in what happens when one of these fails:

- **`try_push`** returns `Error::ProtocolError` and leaves the collection untouched. Use it for values that come from outside the program, such as configuration or user input, so you can report the problem where it occurs.
- **`push`**, and the builder, `Extend`, `FromIterator`, and the `From` conversions, which all use it, add the property anyway and mark the collection invalid. An invalid collection is refused when the packet carrying it is encoded. `is_valid()` tells you beforehand.

```rust
use paho_mqtt_codec::{Properties, Property};

let mut props = Properties::new();
props.try_push(Property::TopicAlias(7)).unwrap();

// Refused, and nothing changes.
assert!(props.try_push(Property::TopicAlias(0)).is_err()); // out of range
assert!(props.try_push(Property::TopicAlias(9)).is_err()); // a repeat
assert_eq!(props.len(), 1);
assert!(props.is_valid());

// `push` takes it, and the collection is now invalid.
props.push(Property::TopicAlias(9));
assert_eq!(props.len(), 2);
assert!(!props.is_valid());

// Taking the offending property back out makes it valid again.
props.retain(|p| *p != Property::TopicAlias(9));
assert!(props.is_valid());
```

### Checking the Properties Allowed in a Packet

Which properties a packet may carry depends on the packet: a Topic Alias belongs in a PUBLISH, a Will Delay Interval only in the Will part of a CONNECT. A packet's encoder checks this for you, but `check_context` lets you check a collection while you're still assembling it. A property not allowed in that packet is `Error::MalformedPacket`, as §2.2.2.2 of the specification defines it:

```rust
use paho_mqtt_codec::{Error, PacketType, Properties, PropertyContext};

let props = Properties::builder().topic_alias(7).finalize();

assert!(props.check_context(PacketType::Publish).is_ok());
assert!(matches!(
    props.check_context(PacketType::Connect),
    Err(Error::MalformedPacket)
));

let will = Properties::builder().will_delay_interval(30).finalize();
assert!(will.check_context(PropertyContext::Will).is_ok());
```

## Finding a Property

These methods ask whether a property is present, and how many times:

```rust
use paho_mqtt_codec::{Properties, PropertyId};

let props = Properties::builder()
    .content_type("text/plain")
    .user("tenant", "acme")
    .user("tenant", "globex")
    .finalize();

assert!(props.contains(PropertyId::ContentType));
assert!(!props.contains(PropertyId::ResponseTopic));

// Only User Property and Subscription Identifier can count above 1.
assert_eq!(props.count(PropertyId::UserProperty), 2);
assert_eq!(props.count(PropertyId::ContentType), 1);
assert_eq!(props.len(), 3); // every property, whatever its identifier

// User properties are searched by key.
assert!(props.contains_user("tenant"));
assert!(!props.contains_user("acme")); // a value isn't a key
```

`get(id)` returns a reference to the first property with that identifier, and `get_at(id, n)` the `n`th, counting from zero. Both return `None` if there's no such property:

```rust
use paho_mqtt_codec::{Properties, Property, PropertyId};

let props = Properties::builder()
    .content_type("text/plain")
    .user("a", "1")
    .user("b", "2")
    .finalize();

assert_eq!(
    props.get(PropertyId::ContentType),
    Some(&Property::ContentType("text/plain".into()))
);
assert_eq!(
    props.get_at(PropertyId::UserProperty, 1),
    Some(&Property::UserProperty("b".into(), "2".into()))
);
assert_eq!(props.get_at(PropertyId::UserProperty, 2), None);
```

## Getting a Property's Value

There are several ways to get at a value, from the most specific to the most general.

### The Per-Property Getters

Each property, apart from User Property, has a getter named `get_` plus the property's name. It returns the value in its own type, or `None` if the property isn't there. This is usually the easiest choice when you know which property you want.

```rust
use paho_mqtt_codec::Properties;

let props = Properties::builder()
    .topic_alias(7)
    .message_expiry_interval(3600)
    .content_type("application/json")
    .retain_available(false)
    .finalize();

let alias: Option<u16> = props.get_topic_alias();
let expiry: Option<u32> = props.get_message_expiry_interval();
let ctype: Option<String> = props.get_content_type();
let retain: Option<bool> = props.get_retain_available();

assert_eq!(alias, Some(7));
assert_eq!(expiry, Some(3600));
assert_eq!(ctype.as_deref(), Some("application/json"));
assert_eq!(retain, Some(false));
assert_eq!(props.get_response_topic(), None);
```

The getters for the string and binary properties return an owned `String` or `Bytes`. A `String` is a copy; cloning a `Bytes` only shares its buffer, so that one's cheap.

### Borrowing a String or Bytes

To read a string or binary value without copying it, as when inspecting a packet you've just decoded, use `get_str` or `get_bytes`, which borrow from the collection:

```rust
use paho_mqtt_codec::{Properties, PropertyId};

let props = Properties::builder()
    .content_type("application/json")
    .correlation_data(&b"req-0001"[..])
    .finalize();

let ctype: Option<&str> = props.get_str(PropertyId::ContentType);
let corr: Option<&[u8]> = props.get_bytes(PropertyId::CorrelationData);

assert_eq!(ctype, Some("application/json"));
assert_eq!(corr, Some(&b"req-0001"[..]));
```

### The Getters by Wire Type

When the identifier is only known at run time, the getters named for a wire type take a `PropertyId`. They return `None` if the property is absent *or* if its value is a different type:

| Getter | Returns | For identifiers of type |
|---|---|---|
| `get_byte(id)` | `Option<u8>` | `Byte` |
| `get_u16(id)` | `Option<u16>` | `U16` |
| `get_u32(id)` | `Option<u32>` | `U32`, and `VarInt` |
| `get_var_int(id)` | `Option<u32>` | `VarInt` only |
| `get_string(id)` | `Option<String>` | `String` |
| `get_binary(id)` | `Option<Bytes>` | `Binary` |
| `get_string_pair(id)` | `Option<(String, String)>` | `StringPair` |

Each also has a form ending in `_at`, such as `get_u32_at(id, n)`, for the `n`th occurrence of an identifier that repeats.

```rust
use paho_mqtt_codec::{Properties, PropertyId};

let props = Properties::builder()
    .receive_maximum(20)
    .maximum_packet_size(65_536)
    .finalize();

assert_eq!(props.get_u16(PropertyId::ReceiveMaximum), Some(20));
assert_eq!(props.get_u32(PropertyId::MaximumPacketSize), Some(65_536));

// The wrong wire type for the identifier gives `None`, as absence does.
assert_eq!(props.get_u32(PropertyId::ReceiveMaximum), None);
```

### Matching on the `Property`

`get` returns the `Property` itself, and a `match` or `if let` on it reaches the value with no copying and no wire-type lookup:

```rust
use paho_mqtt_codec::{Properties, Property, PropertyId};

let props = Properties::builder().response_topic("replies/42").finalize();

if let Some(Property::ResponseTopic(topic)) = props.get(PropertyId::ResponseTopic) {
    assert_eq!(topic, "replies/42");
}
```

### User Properties

User properties are key/value string pairs, and the only property an application defines for itself. Keys need not be unique, and the specification requires the order they were sent in to be kept, so a collection keeps them in order:

```rust
use paho_mqtt_codec::Properties;

let props = Properties::builder()
    .user("tenant", "acme")
    .user("region", "eu-west")
    .user("tenant", "globex")
    .finalize();

// The value of the first property with a key, borrowed.
assert_eq!(props.get_user("tenant"), Some("acme"));
assert_eq!(props.get_user("missing"), None);

// Every pair, in order.
let pairs: Vec<(&str, &str)> = props.user_iter().collect();
assert_eq!(
    pairs,
    [("tenant", "acme"), ("region", "eu-west"), ("tenant", "globex")]
);

// Every value for one key.
let tenants: Vec<&str> = props
    .user_iter()
    .filter(|(k, _)| *k == "tenant")
    .map(|(_, v)| v)
    .collect();
assert_eq!(tenants, ["acme", "globex"]);
```

`get_user` and `user_iter` borrow; `.map(String::from)`, or `.map(|(k, v)| (k.to_string(), v.to_string()))` on the iterator, gives owned strings.

### Repeated Subscription Identifiers

A PUBLISH may carry a Subscription Identifier for each of the client's subscriptions that it matched. Use `get_all` to visit each, or `count` with the `_at` getters:

```rust
use paho_mqtt_codec::{Properties, Property, PropertyId};

let props: Properties = [
    Property::SubscriptionIdentifier(1),
    Property::SubscriptionIdentifier(42),
]
.into();

let ids: Vec<u32> = props
    .get_all(PropertyId::SubscriptionIdentifier)
    .filter_map(|p| match p {
        Property::SubscriptionIdentifier(id) => Some(*id),
        _ => None,
    })
    .collect();
assert_eq!(ids, [1, 42]);

let id = PropertyId::SubscriptionIdentifier;
let ids2: Vec<u32> = (0..props.count(id))
    .filter_map(|n| props.get_var_int_at(id, n))
    .collect();
assert_eq!(ids, ids2);
```

## Iterating Through a Collection

`iter()`, or a `for` loop over `&Properties`, visits every property in order. Matching on each one is the natural way to handle whatever a packet brought:

```rust
use paho_mqtt_codec::{Properties, Property};

let props = Properties::builder()
    .content_type("application/json")
    .message_expiry_interval(60)
    .user("trace-id", "abc123")
    .finalize();

for prop in &props {
    match prop {
        Property::ContentType(ct) => println!("content type: {ct}"),
        Property::MessageExpiryInterval(secs) => println!("expires in {secs} s"),
        Property::UserProperty(k, v) => println!("user property {k} = {v}"),
        other => println!("other: {other:?}"),
    }
}
```

Where you need only the identifiers, `property_id()` gives each one's:

```rust
use paho_mqtt_codec::{Properties, PropertyId};

let props = Properties::builder()
    .content_type("text/plain")
    .topic_alias(3)
    .finalize();

let ids: Vec<PropertyId> = props.iter().map(|p| p.property_id()).collect();
assert_eq!(ids, [PropertyId::ContentType, PropertyId::TopicAlias]);
```

A collection taken by value iterates over owned `Property` values, and converts into a `Vec<Property>`:

```rust
use paho_mqtt_codec::{Properties, Property};

let props = Properties::builder().topic_alias(3).user("k", "v").finalize();
let v: Vec<Property> = props.clone().into();
assert_eq!(v.len(), 2);

for prop in props {
    let _owned: Property = prop;
}
```

## Changing a Collection

`remove(id)` drops every property with an identifier, `remove_user(key)` every user property with a key, and `retain` keeps those for which a closure returns `true`. The first two return how many they removed. `clear()` empties the collection.

```rust
use paho_mqtt_codec::{Properties, Property, PropertyId};

let mut props = Properties::builder()
    .content_type("text/plain")
    .user("tenant", "acme")
    .user("debug", "")
    .user("tenant", "globex")
    .finalize();

assert_eq!(props.remove_user("tenant"), 2);

// Drop the user properties with an empty value.
props.retain(|p| !matches!(p, Property::UserProperty(_, v) if v.is_empty()));
assert_eq!(props.len(), 1);

assert_eq!(props.remove(PropertyId::ContentType), 1);
assert!(props.is_empty());
```

There's no setter that replaces a value. To change one, remove the property and push the new value:

```rust
use paho_mqtt_codec::{Properties, PropertyId};

let mut props = Properties::builder().message_expiry_interval(60).finalize();

props.remove(PropertyId::MessageExpiryInterval);
props.push_message_expiry_interval(300);
assert_eq!(props.get_message_expiry_interval(), Some(300));
```

## Properties in Packets

Every packet type that takes properties has a public `properties` field. Set it when building a packet, and read it from one you've decoded. The packet's encoder checks that each property is allowed in that packet:

```rust
use bytes::BytesMut;
use paho_mqtt_codec::{MqttVersion, Packet, Properties, PropertyId, Publish, RawPacket};

let publish = Publish::builder()
    .topic("sensors/temp")
    .payload(&b"21.5"[..])
    .properties(
        Properties::builder()
            .content_type("text/plain")
            .message_expiry_interval(60)
            .user("unit", "celsius")
            .finalize(),
    )
    .finalize();

let mut buf = BytesMut::new();
Packet::Publish(publish).encode(&mut buf, MqttVersion::V5).unwrap();

// On the receiving side.
let raw = RawPacket::decode(&mut buf).unwrap().unwrap();
let Packet::Publish(received) = Packet::from_raw(raw, MqttVersion::V5).unwrap() else {
    panic!("expected a PUBLISH");
};

let props = &received.properties;
assert_eq!(props.get_str(PropertyId::ContentType), Some("text/plain"));
assert_eq!(props.get_message_expiry_interval(), Some(60));
assert_eq!(props.get_user("unit"), Some("celsius"));
```

The constructors that take optional properties, such as `PubAck::with_properties` and `Disconnect::with_properties`, take `impl Into<Properties>`. You can pass a `Properties`, a `PropertiesBuilder`, a `Vec`, an array, or a slice of `Property`, or `None` for no properties:

```rust
use paho_mqtt_codec::{Properties, Property, PubAck, ReasonCode};

let ack = PubAck::with_properties(
    17,
    ReasonCode::NoMatchingSubscribers,
    Properties::builder().reason_string("nobody is listening"),
);
assert_eq!(ack.properties.get_reason_string().as_deref(), Some("nobody is listening"));

let ack = PubAck::with_properties(
    18,
    ReasonCode::Success,
    [Property::UserProperty("k".into(), "v".into())],
);
assert_eq!(ack.properties.len(), 1);

let ack = PubAck::with_properties(19, ReasonCode::Success, None);
assert!(ack.properties.is_empty());
```

### Encoding and Decoding a Collection on Its Own

A packet encodes and decodes its own properties. To work with a property list directly, as a tool or a custom packet layer might, `Properties` has `encode`, `encoded_size`, and `decode`. They read and write the variable-byte length prefix and then the properties. `decode_in` also checks that each property is allowed in a given packet.

```rust
use bytes::BytesMut;
use paho_mqtt_codec::{MqttVersion, PacketType, Properties};

let props = Properties::builder().topic_alias(9).user("k", "v").finalize();

let mut buf = BytesMut::new();
props.encode(&mut buf, MqttVersion::V5).unwrap();
assert_eq!(buf.len(), props.encoded_size(MqttVersion::V5));

let decoded = Properties::decode_in(&mut buf.freeze(), MqttVersion::V5, PacketType::Publish).unwrap();
assert_eq!(decoded, props);

// Before v5 there are no properties on the wire: none is decoded, an empty
// collection encodes to nothing, and a non-empty one is an error.
let mut v3 = BytesMut::new();
assert_eq!(Properties::new().encoded_size(MqttVersion::V3_1_1), 0);
assert!(props.encode(&mut v3, MqttVersion::V3_1_1).is_err());
```

## The `properties![]` Macro in `paho-mqtt`

The Paho MQTT client crate, `paho-mqtt`, adds a `properties![]` macro that builds a collection from a list of `Property` values. The `Property::` prefix may be left off, since the macro brings the variants into scope:

```rust,ignore
use paho_mqtt::properties;

let props = properties![
    MessageExpiryInterval(60),
    ContentType("application/json".into()),
    UserProperty("trace-id".into(), "abc123".into()),
];
```

This is the same as converting an array, `Properties::from([Property::MessageExpiryInterval(60), …])`, which works in the codec on its own.

## Quick Reference

**Building**

| To | Use |
|---|---|
| Start empty | `Properties::new()` |
| Build in one expression | `Properties::builder().content_type(..).user(k, v).finalize()` |
| Add a known property | `props.push_content_type(..)`, `props.push_topic_alias(..)`, … |
| Add a user property | `props.push_user(k, v)`, or `.user(k, v)` on the builder |
| Add any `Property` | `props.push(p)`, or `props.try_push(p)?` to refuse a bad one |
| Add an interval as a `Duration` | `props.try_push_message_expiry(d)?`, and the others in [the table above](#time-intervals-as-a-duration) |
| Convert | `Properties::from(vec)`, `[p1, p2].into()`, `iter.collect()`, `props.extend(iter)` |

**Reading**

| To | Use |
|---|---|
| Test for a property | `props.contains(id)`, `props.count(id)`, `props.contains_user(key)` |
| Get a known property's value | `props.get_content_type()`, `props.get_topic_alias()`, … |
| Borrow a string or bytes | `props.get_str(id)`, `props.get_bytes(id)` |
| Get a value by identifier | `props.get_u16(id)`, `props.get_string(id)`, …, and the `_at` forms |
| Get the `Property` | `props.get(id)`, `props.get_at(id, n)` |
| Get a user property | `props.get_user(key)`, `props.user_iter()` |
| Visit every occurrence of one identifier | `props.get_all(id)` |
| Visit every property | `props.iter()`, `for p in &props` |

**Checking and changing**

| To | Use |
|---|---|
| Check that it will encode | `props.is_valid()` |
| Check it for a packet | `props.check_context(PacketType::Publish)` |
| Remove | `props.remove(id)`, `props.remove_user(key)`, `props.retain(f)`, `props.clear()` |
