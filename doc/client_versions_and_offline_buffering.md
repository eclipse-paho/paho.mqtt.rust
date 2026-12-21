# Client Versions and Offline Buffering

This describes how an application chooses the MQTT version for a client, and how to set up the client to buffer messages while it's disconnected. The two are related: a client that can publish before it connects needs to know its MQTT version from the start.

This applies to the Paho Rust library v0.14.2 and later, which follows the same rules as the Paho C++ library v1.7.0.

## Contents

- [Choosing the MQTT version](#choosing-the-mqtt-version)
    - [Versions](#versions)
    - [In the create options](#in-the-create-options)
    - [In the connect options](#in-the-connect-options)
    - [How they combine](#how-they-combine)
- [Offline buffering](#offline-buffering)
    - [The options](#the-options)
    - [No buffering](#no-buffering)
    - [Buffering while reconnecting](#buffering-while-reconnecting)
    - [Publishing at any time](#publishing-at-any-time)
    - [When the buffer is full](#when-the-buffer-is-full)
    - [Keeping messages across restarts](#keeping-messages-across-restarts)
- [Quick reference](#quick-reference)


## Choosing the MQTT version

### Versions

The version can be given as an `MqttVersion` or as one of the integer constants:

| `MqttVersion` | Constant | Meaning |
|---|---|---|
| `Default` | `MQTT_VERSION_DEFAULT` (0) | Any v3.x. Tries v3.1.1, then v3.1 if the server rejects it. |
| `V3_1` | `MQTT_VERSION_3_1` (3) | Only v3.1 |
| `V3_1_1` | `MQTT_VERSION_3_1_1` (4) | Only v3.1.1 |
| `V5` | `MQTT_VERSION_5` (5) | Only v5 |

The version can be set in two places: the create options, for the client, and the connect options, for each connection.

### In the create options

The version in the create options is the client's version. Set it with `CreateOptionsBuilder::mqtt_version()`, or start with `CreateOptionsBuilder::new_v3()` for any v3.x.

- **Not set:** the client can connect with any version. Connect options that don't set a version connect with v3.x.
- **Set:** connect options that don't set a version connect with this one. Connect options that set a version still use theirs, unless the version is locked (see [Publishing at any time](#publishing-at-any-time)). But a client created for v3 can't connect with v5: the Paho C library refuses it with `Error::WrongMqttVersion`.

`AsyncClient::mqtt_version()` returns the version of the current or most recent connection. Before `connect()` is called, it returns the version from the create options, which is v5 if it wasn't set.

This client connects with v5 whenever its connect options don't say otherwise:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_versions_v5")
        .mqtt_version(mqtt::MqttVersion::V5)
        .create_client()?;

    // No version in the options, so this connects with v5.
    cli.connect(None).wait()?;
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);

    cli.disconnect(None).wait()?;
    Ok(())
}
```

### In the connect options

These set the version for a connection:

| Constructor | Version |
|---|---|
| `ConnectOptionsBuilder::new_v3()` | Any v3.x |
| `ConnectOptionsBuilder::new_v5()`, `ConnectOptions::new_v5()` | v5 |
| `ConnectOptionsBuilder::new_ws_v5()`, `ConnectOptions::new_ws_v5()` | v5, over WebSockets |
| `ConnectOptionsBuilder::with_mqtt_version(ver)`, `ConnectOptions::with_mqtt_version(ver)` | `ver` |

These don't set one, and use the client's version from the create options, or v3.x if it has none:

| Constructor |
|---|
| `ConnectOptionsBuilder::new()`, `ConnectOptions::new()`, `ConnectOptions::default()` |
| `ConnectOptionsBuilder::new_ws()`, `ConnectOptions::new_ws()` |
| `connect(None)` |

Some builder options also set the version:

- `clean_start()` and `properties()` are only for v5, so they switch the options to v5.
- `clean_session()` is only for v3. On v5 options, it switches them to any v3.x. On options without a version, it doesn't set one.

When options without a version connect with v5, their v3 session settings are converted. A clean session (`clean_session(true)`, the default) becomes a clean start. A persistent session (`clean_session(false)`) becomes a session that doesn't start clean, and that never expires, as a v3 session doesn't. If the options set the `SessionExpiryInterval` property, that's used instead.

So the same connect options can be used with a client created for v3 or for v5. Here, a persistent session is kept by the server after the client disconnects:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_versions_session")
        .mqtt_version(mqtt::MQTT_VERSION_5)
        .create_client()?;

    // Connects with v5, not clean start, and a session that doesn't expire.
    let conn_opts = mqtt::ConnectOptionsBuilder::new()
        .clean_session(false)
        .finalize();

    let rsp = cli.connect(conn_opts.clone()).wait()?;
    println!("Session present: {}", rsp.connect_response().unwrap().session_present);

    cli.subscribe("test/versions", mqtt::QOS_1).wait()?;
    cli.disconnect(None).wait()?;

    // The server kept the session, with the subscription.
    let rsp = cli.connect(conn_opts).wait()?;
    assert!(rsp.connect_response().unwrap().session_present);

    cli.disconnect(None).wait()?;
    Ok(())
}
```

The server keeps this session until a client with the same ID connects with a clean session or clean start.

To connect with a different version than the client's, set it in the connect options:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_versions_v3")
        .mqtt_version(mqtt::MqttVersion::V3_1_1)
        .create_client()?;

    // The version in the connect options is used.
    let conn_opts = mqtt::ConnectOptionsBuilder::new_v5()
        .clean_start(true)
        .finalize();

    cli.connect(conn_opts).wait()?;
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);

    cli.disconnect(None).wait()?;
    Ok(())
}
```

Note that the Paho C library doesn't let a client that has connected with v3 then connect with v5. It fails with `Error::WrongMqttVersion`. Going from v5 to v3 works.

### How they combine

| Create options | Connect options | Connects with |
|---|---|---|
| Not set | Not set | Any v3.x |
| Not set | v5 | v5 |
| v5 | Not set | v5, with the session settings converted |
| v5 | v3.1.1 | v3.1.1, or **`WrongMqttVersion`** if the version is locked |
| v3.1.1 | Not set | v3.1.1 |
| v3.1.1 | Any v3.x | v3.1.1 |
| v3.1.1 | v5 | **`WrongMqttVersion`**: the C library refuses it |
| Any v3.x | v3.1.1 | v3.1.1, even if the version is locked |


## Offline buffering

### The options

Offline buffering is set in the create options:

| `CreateOptionsBuilder` | Default | Meaning |
|---|---|---|
| `send_while_disconnected(on)` | off | Queue messages published while disconnected, after `connect()` was called. |
| `allow_disconnected_send_at_anytime(on)` | off | Also queue messages before `connect()` is called, and after `disconnect()`. Needs `send_while_disconnected()`. |
| `max_buffered_messages(n)` | 100 | The most messages that can be queued. This also counts messages waiting to be sent while connected, so the minimum is 4. Zero turns off `send_while_disconnected()`. |
| `delete_oldest_messages(on)` | off | When the queue is full, drop the oldest message, instead of failing the publish. |
| `persistence(...)` | none | Where to save messages, so they aren't lost if the application stops. |
| `restore_messages(on)` | on | Load saved messages when the client is created. |
| `persist_qos0(on)` | on | Save QoS 0 messages as well. |

Whether a publish while disconnected is queued or fails with `Error::Disconnected`:

| Options | Before `connect()` | Connection lost | After `disconnect()` |
|---|---|---|---|
| Neither | Fails | Fails | Fails |
| `send_while_disconnected()` | Fails | Queued | Fails |
| Both, with an MQTT version | Queued | Queued | Queued |
| Both, without an MQTT version | Fails, with "wrong MQTT version" | Queued | Queued |

Queued messages are sent when the client connects again. They're sent in the order they were published.

### No buffering

By default, a publish while the client is disconnected fails with `Error::Disconnected`. `try_publish()` returns the message with the error, so the application can keep it and try again later:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::AsyncClient::new("mqtt://localhost:1883")?;

    let msg = mqtt::Message::new("test/versions", "Hello", mqtt::QOS_1);

    match cli.try_publish(msg) {
        Err(mqtt::Error::Publish(rc, msg)) => {
            // rc is the "disconnected" code. Keep the message for later.
            println!("Not sent ({}): {}", mqtt::Error::from(rc), msg);
        }
        _ => unreachable!(),
    }
    Ok(())
}
```

### Buffering while reconnecting

With `send_while_disconnected()`, an application can keep publishing while the client is reconnecting after a lost connection. This is usually used with automatic reconnect, so the client reconnects and sends the queue without the application doing anything.

Messages are only queued after `connect()` is called. A publish before that, or after `disconnect()`, fails with `Error::Disconnected`, as without buffering. So the MQTT version is known when the messages are queued, and it doesn't need to be set in the create options.

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_buffer_reconnect")
        .send_while_disconnected(true)
        .max_buffered_messages(1000)
        .create_client()?;

    let conn_opts = mqtt::ConnectOptionsBuilder::new_v5()
        .automatic_reconnect(Duration::from_secs(1), Duration::from_secs(30))
        .finalize();

    cli.connect(conn_opts).wait()?;

    // If the connection is lost, these are queued, and sent after the
    // client reconnects.
    for i in 0..10 {
        let msg = mqtt::Message::new("test/versions", format!("Reading {}", i), mqtt::QOS_1);
        cli.publish(msg);
    }

    cli.disconnect(None).wait()?;
    Ok(())
}
```

Don't wait for the token of a queued message while the client is disconnected, unless with a timeout. It only completes after the client reconnects and sends the message.

### Publishing at any time

With `allow_disconnected_send_at_anytime()` as well, messages are also queued before `connect()` is called, and after `disconnect()`. For example, an application can collect data as soon as it starts, before it has a network connection.

The client then needs its MQTT version from the start, since the C library saves the queued messages under names that depend on the version. If it then connected with another version, it would look for the messages under the wrong names, and would send them again every time it restarted. So:

- **Set the version in the create options.** It's then locked: connecting with another version fails with `Error::WrongMqttVersion`. A client created for any v3.x (`MqttVersion::Default`) can still connect with v3.1 or v3.1.1.
- **Without a version in the create options,** publishing fails with `Error::Publish`, with the "wrong MQTT version" code, until `connect()` is called. After that it works, even before the connection completes.

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_buffer_anytime")
        .mqtt_version(mqtt::MqttVersion::V5)
        .send_while_disconnected(true)
        .allow_disconnected_send_at_anytime(true)
        .create_client()?;

    // Queued before connecting.
    let tok = cli.publish(mqtt::Message::new("test/versions", "Early", mqtt::QOS_1));

    // Another version is rejected, since there could be queued messages.
    let res = cli.connect(mqtt::ConnectOptionsBuilder::new_v3().finalize()).wait();
    assert!(matches!(res, Err(mqtt::Error::WrongMqttVersion)));

    // No version in the options, so this uses v5, and sends the queue.
    cli.connect(None).wait()?;
    tok.wait()?;

    cli.disconnect(None).wait()?;
    Ok(())
}
```

Without a version in the create options, the application has to call `connect()` before it publishes:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_buffer_no_version")
        .send_while_disconnected(true)
        .allow_disconnected_send_at_anytime(true)
        .create_client()?;

    let msg = mqtt::Message::new("test/versions", "Too soon", mqtt::QOS_1);
    match cli.try_publish(msg) {
        Err(mqtt::Error::Publish(rc, _msg)) => {
            println!("Not queued: {}", mqtt::Error::from(rc))
        }
        _ => unreachable!(),
    }

    // After calling connect(), the version is known.
    let conn_tok = cli.connect(mqtt::ConnectOptions::new_v5());
    let tok = cli.publish(mqtt::Message::new("test/versions", "Queued", mqtt::QOS_1));

    conn_tok.wait()?;
    tok.wait()?;

    cli.disconnect(None).wait()?;
    Ok(())
}
```

### When the buffer is full

When the queue holds `max_buffered_messages()` messages, a publish fails with `Error::MaxBufferedMessages`. With `delete_oldest_messages(true)`, the oldest message is dropped instead, which suits data where only the latest values matter:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_buffer_full")
        .mqtt_version(mqtt::MqttVersion::V5)
        .send_while_disconnected(true)
        .allow_disconnected_send_at_anytime(true)
        .max_buffered_messages(10)
        .delete_oldest_messages(true)
        .create_client()?;

    // Only the last 10 are kept.
    for i in 0..25 {
        let msg = mqtt::Message::new("test/versions", format!("Reading {}", i), mqtt::QOS_0);
        cli.try_publish(msg)?;
    }

    cli.connect(None).wait()?;
    cli.disconnect(None).wait()?;
    Ok(())
}
```

### Keeping messages across restarts

By default, queued messages are only kept in memory, and are lost if the application stops. To keep them, set a persistence store in the create options: `PersistenceType::File` for files in the current directory, a path for files in another directory, or `user_persistence()` for a store that the application provides.

When the client is created again with the same client ID and server URI, it loads the saved messages, and sends them after it connects, before any new ones. Turn this off with `restore_messages(false)`. QoS 0 messages are saved too, unless `persist_qos0(false)`.

File persistence keeps the messages for each client in a directory named after its client ID and server URI. A client created with a different server URI, even for the same server, uses a different directory, and won't find the saved messages.

This application can be stopped while it's disconnected. The next time it runs, it sends the readings it saved before collecting new ones:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri("mqtt://localhost:1883")
        .client_id("rust_buffer_restart")
        .mqtt_version(mqtt::MqttVersion::V5)
        .persistence("persist")
        .send_while_disconnected(true)
        .allow_disconnected_send_at_anytime(true)
        .create_client()?;

    // Saved in the "persist" directory until they're sent.
    for i in 0..5 {
        let msg = mqtt::Message::new("test/versions", format!("Reading {}", i), mqtt::QOS_1);
        cli.publish(msg);
    }

    // Also sends any messages saved by an earlier run.
    if cli.connect(None).wait().is_ok() {
        cli.disconnect(None).wait()?;
    }
    Ok(())
}
```

If the application publishes before connecting, keep the same MQTT version between runs. The version is locked for each run, but the client can't tell that an earlier run saved messages with another one.

A store from `user_persistence()` must be able to remove keys that don't exist, since the library asks to remove every key that it might have used for a message. If `ClientPersistence::remove()` returns an error, the library checks `contains_key()`, and only reports the error if the key is still there.


## Quick reference

| To... | Create options | Connect options |
|---|---|---|
| Connect with any version, chosen at connect time | No version | A version, or none for v3.x |
| Use one version for every connection | `mqtt_version(ver)` | No version |
| Buffer while reconnecting | `send_while_disconnected(true)` | `automatic_reconnect(...)` |
| Publish before connecting | `mqtt_version(ver)`, `send_while_disconnected(true)`, `allow_disconnected_send_at_anytime(true)` | No version, or the same version |
| Keep queued messages across restarts | The above, with `persistence(...)` and a fixed `client_id(...)` | |
| Keep only the newest messages when full | `max_buffered_messages(n)`, `delete_oldest_messages(true)` | |
