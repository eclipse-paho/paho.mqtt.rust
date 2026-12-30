# Persistent Server Sessions

This document explains how a client keeps its session on the MQTT server from one connection to the next, so that its subscriptions survive, and messages sent to it while it was away are waiting when it comes back. It covers the *clean session* flag of MQTT v3, the *clean start* flag and *session expiry interval* of MQTT v5, how a v5 `disconnect()` can change the expiry, and how the Paho Rust client acts on each.

## Contents

- [Summary](#summary)
- [What a Session Holds](#what-a-session-holds)
- [MQTT v3: Clean Session](#mqtt-v3-clean-session)
- [MQTT v5: Clean Start and Session Expiry](#mqtt-v5-clean-start-and-session-expiry)
- [Zero or No Property](#zero-or-no-property)
- [Combinations in MQTT v5](#combinations-in-mqtt-v5)
- [What the Server Decides](#what-the-server-decides)
- [Changing the Expiry When Disconnecting](#changing-the-expiry-when-disconnecting)
- [Sessions and the Will Message](#sessions-and-the-will-message)
- [Automatic Reconnects](#automatic-reconnects)
- [Clients Without an ID](#clients-without-an-id)
- [The Client's Half of the Session](#the-clients-half-of-the-session)
- [Differences From v1.x](#differences-from-v1x)

## Summary

| Goal | MQTT v3.1.1 | MQTT v5 |
|---|---|---|
| A fresh session that ends with the connection (the default) | `clean_session(true)` | `clean_start(true)`, no session expiry |
| Resume a session and keep it for an hour after disconnecting | `clean_session(false)` (kept with no time limit) | `clean_start(false)`, `session_expiry_hours(1)` |
| Resume a session and keep it with no time limit | `clean_session(false)` | `clean_start(false)`, `session_expiry_interval(u32::MAX)` |
| Start afresh, but keep this session through network drops | Not possible | `clean_start(true)`, a non-zero session expiry |
| End a kept session for good when disconnecting | Reconnect with `clean_session(true)`, then disconnect | `disconnect()` with `session_expiry_interval(0)` |

A durable MQTT v5 client, one that never misses a message sent while it was away, looks like this:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    // A session is found again by its client ID, so it must be fixed.
    let cli = mqtt::Client::new(mqtt::CreateOptions::new(
        "tcp://localhost:1883",
        "sensor-gateway-17",
    ))?;

    let opts = mqtt::ConnectOptionsBuilder::new_v5()
        .clean_start(false) // resume the session if the server has it
        .session_expiry_hours(24) // and keep it for a day after we go
        .finalize();

    let rsp = cli.connect(opts)?;
    if !rsp.session_present {
        // A new session: the server has no subscriptions for us yet.
        cli.subscribe("sensors/#", mqtt::QOS_1)?;
    }
    Ok(())
}
```

## What a Session Holds

An MQTT session is the state the client and server keep about each other, found again by the client ID. The server's half holds:

- the client's subscriptions;
- QoS 1 and QoS 2 messages that matched a subscription while the client was disconnected, queued for it;
- QoS 1 and QoS 2 messages sent to the client but not yet acknowledged;
- QoS 2 messages received from the client whose exchange has not finished;
- with MQTT v5, a Will message waiting for its delay to pass.

The client's half holds the QoS 1 and QoS 2 messages it published that the server hasn't acknowledged, and the QoS 2 messages it received whose exchange hasn't finished. The Paho client keeps this half for you; see [The Client's Half of the Session](#the-clients-half-of-the-session).

QoS 0 messages are never kept for a disconnected client: a persistent session only helps with QoS 1 and QoS 2, in both the subscription and the publish.

When a client connects, the server's CONNACK says whether it found a session for it: `ConnectResponse::session_present`. A client that gets `false` has to make its subscriptions again.

## MQTT v3: Clean Session

MQTT v3.1 and v3.1.1 have a single flag, *clean session*, that decides two things at once:

- `true`: any session the server holds for this client ID is discarded when it connects, and the new session ends when the connection does. Nothing is kept between connections. This is the default.
- `false`: the server resumes the session it holds for this client ID, or starts one if it has none, and keeps it after the connection ends, with no time limit.

The specification sets no limit on how long a v3 session is kept, so a server keeps it until its own policy says otherwise. Mosquitto, for example, keeps it forever unless `persistent_client_expiration` is set. A client that stops using an ID should end its session, by connecting once more with a clean session.

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new(mqtt::CreateOptions::new_v3(
        "tcp://localhost:1883",
        "sensor-gateway-17",
    ))?;

    let opts = mqtt::ConnectOptionsBuilder::new_v3()
        .clean_session(false)
        .finalize();

    let rsp = cli.connect(opts)?;
    println!("Session present: {}", rsp.session_present);
    if !rsp.session_present {
        cli.subscribe("sensors/#", mqtt::QOS_1)?;
    }

    // ... later, when this client ID is retired for good: a clean session
    // discards what the server kept, and ends with the connection.
    cli.disconnect(None)?;
    cli.connect(mqtt::ConnectOptionsBuilder::new_v3().clean_session(true).finalize())?;
    cli.disconnect(None)?;
    Ok(())
}
```

A v3 session can only be found again by its client ID, so with MQTT v3.1.1, `connect()` refuses `clean_session(false)` with an empty client ID, failing with `Error::InvalidArgument`. MQTT v3.1 needs a client ID even for a clean session.

## MQTT v5: Clean Start and Session Expiry

MQTT v5 splits the v3 flag in two, so that the beginning and the end of a session are chosen separately:

- **Clean start** (`clean_start`) decides only what happens at connect time. `true` discards any session the server holds for this client ID and starts a new one; `false` resumes the session if there is one, and starts a new one if not. The default is `true`.
- **Session expiry interval** (the v5 `SessionExpiryInterval` property of the CONNECT) decides only how long the session is kept *after* the connection ends, counted from when it ends.

The interval is a number of seconds, with two special values:

| Session expiry interval | The session after the connection ends |
|---|---|
| Not set, or `0` (the default) | Ends with the connection |
| `1` to `4_294_967_294` seconds | Kept for that long, then discarded if the client hasn't come back |
| `u32::MAX` (`0xFFFF_FFFF`) | Never expires |

So in MQTT v5, `clean_start(false)` on its own does **not** make a session last: with the default expiry of 0 the server still discards the session as soon as the connection ends, and the next connection gets `session_present == false`. A session outlives its connection only with a non-zero expiry.

`ConnectOptionsBuilder` sets the interval with any of these, each replacing a value set earlier:

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

fn main() {
    let mut b = mqtt::ConnectOptionsBuilder::new_v5();
    b.clean_start(false);

    b.session_expiry(Duration::from_secs(90)); // a fraction of a second rounds up
    b.session_expiry_interval(3600); // in seconds, as on the wire
    b.session_expiry_minutes(30);
    b.session_expiry_hours(12);
    b.session_expiry_days(7);
    b.session_expiry_interval(u32::MAX); // never expires
    b.session_expiry(Duration::MAX); // the same: anything over u32::MAX seconds

    let opts = b.finalize();
    assert!(!opts.clean_start());
}
```

The session expiry is one of the connect properties, and `properties()` replaces the whole collection, so call it before the `session_expiry` setters, not after. The property can also be put in the collection directly, as `Property::SessionExpiryInterval(secs)`.

Like every property, the session expiry is MQTT v5 only: on a v3 connection it fails the connect with `Error::WrongMqttVersion`, rather than being dropped. `clean_start()` and `clean_session()` set the same flag, so either spelling works with either version.

## Zero or No Property

Three packets can carry the session expiry interval: the client's CONNECT, the server's CONNACK, and the client's DISCONNECT. In the CONNECT, leaving the property out and setting it to 0 are the same. The specification says so (MQTT v5 §3.1.2.11.2): *"If the Session Expiry Interval is absent the value 0 is used. If it is set to 0, or is absent, the Session ends when the Network Connection is closed."* The only difference is that leaving it out saves 5 bytes on the wire.

The client treats the two the same way too. A CONNECT with no expiry and one with `session_expiry_interval(0)`:

- both give a session that ends with the connection, so the client discards its own half of the session when the connection closes;
- both forbid a non-zero expiry in the DISCONNECT, which `disconnect()` refuses; see [Changing the Expiry When Disconnecting](#changing-the-expiry-when-disconnecting).

In the other two packets, though, leaving the property out and sending 0 mean different things:

| Packet | Property left out | Set to 0 |
|---|---|---|
| CONNECT, from the client | The session ends with the connection | The same |
| CONNACK, from the server | The server uses the client's value | The server overrides the client's value: the session ends with the connection |
| DISCONNECT, from the client | The expiry agreed at connect time stays in force | The session ends now, whatever was agreed at connect time |

For the CONNACK, `ConnectResponse::session_expiry()` is `None` when the server left the property out and took the client's value, and `Some(Duration::ZERO)` when it set 0; see [What the Server Decides](#what-the-server-decides).

For the DISCONNECT, this is the difference between `disconnect(None)`, which sends no expiry and leaves a kept session alone, and a disconnect with `session_expiry_interval(0)`, which ends it:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new(mqtt::CreateOptions::new("tcp://localhost:1883", "zero-demo"))?;
    let opts = || {
        mqtt::ConnectOptionsBuilder::new_v5()
            .clean_start(false)
            .session_expiry_hours(1)
            .finalize()
    };

    cli.connect(opts())?;
    cli.disconnect(None)?; // no expiry sent: the hour agreed at connect time holds
    assert!(cli.connect(opts())?.session_present);

    // An expiry of 0 sent: the session ends now.
    cli.disconnect(mqtt::DisconnectOptionsBuilder::new().session_expiry_interval(0))?;
    assert!(!cli.connect(opts())?.session_present);

    cli.disconnect(mqtt::DisconnectOptionsBuilder::new().session_expiry_interval(0))?;
    Ok(())
}
```

## Combinations in MQTT v5

The two settings combine in four ways:

| `clean_start` | Session expiry | At connect | After the connection ends | Use it for |
|---|---|---|---|---|
| `true` | `0` | Discard any old session; start a new one | The session ends | A client that needs nothing from earlier, such as a dashboard showing live values. The default, and the same as v3's clean session. |
| `false` | `0` | Resume the session, if the server still has one | The session ends | Collecting what an earlier connection left, once, then cleaning up: the session it resumes ends with this connection. |
| `true` | `N` or `u32::MAX` | Discard any old session; start a new one | Kept for `N` seconds, or forever | A program that should start from a clean slate each time it runs, but not lose its subscriptions or messages when the network drops while it runs. |
| `false` | `N` or `u32::MAX` | Resume the session, if the server still has one | Kept for `N` seconds, or forever | A durable client, which picks up where it left off, including after a restart. With `u32::MAX`, the same as v3's `clean_session(false)`. |

Each of these, tested against Mosquitto, with the same client ID:

```rust
use paho_mqtt as mqtt;

fn connect(cli: &mqtt::Client, clean: bool, expiry: u32) -> mqtt::Result<bool> {
    let opts = mqtt::ConnectOptionsBuilder::new_v5()
        .clean_start(clean)
        .session_expiry_interval(expiry)
        .finalize();
    Ok(cli.connect(opts)?.session_present)
}

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new(mqtt::CreateOptions::new(
        "tcp://localhost:1883",
        "session-demo",
    ))?;

    // The default: nothing is kept, so there is nothing to resume.
    assert!(!connect(&cli, true, 0)?);
    cli.disconnect(None)?;
    assert!(!connect(&cli, false, 0)?);
    cli.disconnect(None)?;

    // Keep the session for an hour; the next connection resumes it.
    assert!(!connect(&cli, true, 3600)?);
    cli.subscribe("demo/#", mqtt::QOS_1)?;
    cli.disconnect(None)?;
    assert!(connect(&cli, false, 3600)?); // the subscription is still there
    cli.disconnect(None)?;

    // A clean start throws a kept session away, subscription and all.
    assert!(!connect(&cli, true, 3600)?);
    cli.disconnect(None)?;
    Ok(())
}
```

Messages published to a subscription while its client is away are queued in the session, and delivered when it reconnects. Start consuming before connecting, because the server sends them right after its CONNACK:

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

fn main() -> mqtt::Result<()> {
    let opts = || {
        mqtt::ConnectOptionsBuilder::new_v5()
            .clean_start(false)
            .session_expiry_hours(1)
            .finalize()
    };
    let create = mqtt::CreateOptions::new("tcp://localhost:1883", "queue-demo");

    // Subscribe at QoS 1, then go away. The server keeps the session.
    let cli = mqtt::Client::new(create)?;
    cli.connect(opts())?;
    cli.subscribe("demo/queue", mqtt::QOS_1)?;
    cli.disconnect(None)?;

    // Someone publishes while we're gone.
    let publisher = mqtt::Client::new("tcp://localhost:1883")?;
    publisher.connect(None)?;
    publisher.publish(mqtt::Message::new("demo/queue", "while you were away", mqtt::QOS_1))?;
    publisher.disconnect(None)?;

    // Come back: the session is resumed, and the message is waiting.
    let rx = cli.start_consuming();
    let rsp = cli.connect(opts())?;
    assert!(rsp.session_present);
    if let Ok(Some(msg)) = rx.recv_timeout(Duration::from_secs(5)) {
        println!("{}", msg.payload_str_lossy());
    }
    cli.disconnect(None)?;
    Ok(())
}
```

## What the Server Decides

The server may grant a different session expiry from the one asked for, for example to cap it at a limit of its own. It then names the interval it will use in the CONNACK, and that is the one in force. `ConnectResponse::session_expiry()` gives it; it is `None` when the server took the client's value as it was.

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new(mqtt::CreateOptions::new("tcp://localhost:1883", "my-id"))?;
    let asked = Duration::from_secs(7 * 86_400);
    let rsp = cli.connect(
        mqtt::ConnectOptionsBuilder::new_v5()
            .clean_start(false)
            .session_expiry(asked)
            .finalize(),
    )?;

    match rsp.session_expiry() {
        Some(granted) if granted.is_zero() => println!("The server won't keep our session"),
        Some(granted) => println!("The server keeps our session for {granted:?}"),
        None => println!("The server keeps our session for {asked:?}, as asked"),
    }
    Ok(())
}
```

The client follows the server's value too. When it ends up 0, the client treats the session as one that ends with the connection, as described in [The Client's Half of the Session](#the-clients-half-of-the-session).

`session_present` is also the server's word. A server may lose a session, for example by restarting without saving it, and then answers `false` to a client that expected `true`. Check it on every connect rather than assuming it from the options. A clean start is always answered with `false`; a server that answers `true` breaks the protocol, and the client closes the connection with `Error::ProtocolViolation`.

## Changing the Expiry When Disconnecting

With MQTT v5, the client's DISCONNECT can carry a new session expiry interval, replacing the one agreed at connect time. `DisconnectOptionsBuilder` has the same setters as the connect options: `session_expiry`, `session_expiry_interval`, `session_expiry_minutes`, `session_expiry_hours`, and `session_expiry_days`. This applies only to a disconnect the client makes; when the connection is lost, the interval agreed at connect time holds.

There are three uses for it:

- **End a kept session now**, with an expiry of 0. A durable client that is shutting down for good, or a program that has finished with its client ID, leaves nothing behind on the server:

  ```rust
  use paho_mqtt as mqtt;

  fn shut_down(cli: &mqtt::Client) -> mqtt::Result<()> {
      cli.disconnect(mqtt::DisconnectOptionsBuilder::new().session_expiry_interval(0))
  }
  ```

- **Keep it for longer** than was agreed, or for less, when the client knows how long it will be away, such as for planned maintenance:

  ```rust
  use paho_mqtt as mqtt;

  fn go_offline_for_maintenance(cli: &mqtt::Client) -> mqtt::Result<()> {
      let opts = mqtt::DisconnectOptionsBuilder::new()
          .session_expiry_days(3)
          .reason_string("maintenance")
          .finalize();
      cli.disconnect(opts)
  }
  ```

- **Keep it unchanged**, by leaving the property out: `disconnect(None)`.

A session that was to end with the connection can't be made to last when disconnecting: if the CONNECT asked for an expiry of 0, or for none, the specification makes a non-zero one in the DISCONNECT a protocol error, and the server would not take it as a proper DISCONNECT, publishing the Will. So `disconnect()` refuses it before sending anything, with `Error::InvalidArgument`, and the client stays connected:

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new(mqtt::CreateOptions::new("tcp://localhost:1883", "my-id"))?;
    cli.connect(mqtt::ConnectOptionsBuilder::new_v5().finalize())?; // expiry 0

    let res = cli.disconnect(mqtt::DisconnectOptionsBuilder::new().session_expiry_hours(1));
    assert!(matches!(res, Err(mqtt::Error::InvalidArgument(_))));

    cli.disconnect(None)?; // still connected, so this one goes through
    Ok(())
}
```

To be able to lengthen a session when disconnecting, connect with a non-zero expiry, even a short one.

MQTT v3 has no DISCONNECT properties. A `disconnect()` on a v3 connection with any of these set fails with `Error::WrongMqttVersion`.

## Sessions and the Will Message

A Will message is published by the server when the connection ends without a proper DISCONNECT, or when the client disconnects with the reason code `DisconnectWithWillMessage` (`DisconnectOptionsBuilder::publish_will_message()`). An ordinary `disconnect()` discards it.

With MQTT v5, a Will can wait for a delay, set with `ConnectOptionsBuilder::will_delay()`, so that a client that loses its connection and comes back quickly doesn't announce itself as gone. The delay is tied to the session: the server publishes the Will when the delay passes **or when the session ends, whichever comes first**, and a client that reconnects to the same session before then stops it. So:

- with a session expiry of 0, the session ends with the connection, and the Will goes out at once, whatever the delay;
- a delay longer than the session expiry acts as the session expiry;
- a disconnect that sends `DisconnectWithWillMessage` together with a session expiry of 0 publishes the Will at once.

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

fn main() {
    let will = mqtt::Message::new("status/gateway-17", "offline", mqtt::QOS_1);
    let _opts = mqtt::ConnectOptionsBuilder::new_v5()
        .clean_start(false)
        .session_expiry_hours(1) // must be at least the delay, or the delay is cut short
        .will_message(will)
        .will_delay(Duration::from_secs(30)) // ride out a short network drop
        .finalize();
}
```

## Automatic Reconnects

With `automatic_reconnect()`, the client reconnects with the same connect options each time, clean start included. So with the default `clean_start(true)`, **every reconnect starts a new session**: the subscriptions are gone, messages published to them during the outage are lost, and the client's own unacknowledged QoS 1 and QoS 2 publishes fail (see below).

There are two ways to deal with that:

- Keep the session across the outage, with `clean_start(false)` and a session expiry longer than any outage you want to ride out. The reconnect resumes the session, and nothing is lost.
- Make the subscriptions again on each connect, in the connected callback, when `session_present` is `false`. Messages published during the outage are still lost.

They can be combined, so that a durable client also recovers when the server has lost its session:

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::AsyncClient::new(mqtt::CreateOptions::new(
        "tcp://localhost:1883",
        "sensor-gateway-17",
    ))?;

    // Runs after every successful connect, the reconnects included.
    cli.set_connected_callback(|cli, rsp| {
        if !rsp.session_present {
            cli.subscribe("sensors/#", mqtt::QOS_1);
        }
    });

    let opts = mqtt::ConnectOptionsBuilder::new_v5()
        .clean_start(false)
        .session_expiry_hours(1)
        .automatic_reconnect(Duration::from_secs(1), Duration::from_secs(30))
        .finalize();

    cli.connect(opts).wait()?;
    Ok(())
}
```

## Clients Without an ID

A session is found again by its client ID. A v3.1.1 client with an empty ID can only use a clean session, as above.

An MQTT v5 client may connect with an empty ID whatever its settings, and the server then assigns one, which `ConnectResponse::assigned_client_id()` gives. The Paho client uses the assigned ID from then on: `client_id()` returns it, and an automatic or explicit reconnect sends it, so it resumes the same session. A new client, or the program run again, knows nothing of it, though, so an assigned ID is good for riding out network drops, not restarts. To resume after a restart, save the assigned ID and create the next client with it, or give the client a fixed ID in the first place.

```rust
use paho_mqtt as mqtt;

fn main() -> mqtt::Result<()> {
    let cli = mqtt::Client::new(mqtt::CreateOptions::new("tcp://localhost:1883", ""))?;
    let rsp = cli.connect(
        mqtt::ConnectOptionsBuilder::new_v5()
            .clean_start(false)
            .session_expiry_minutes(10)
            .finalize(),
    )?;
    if let Some(id) = rsp.assigned_client_id() {
        println!("The server named us {id}");
        assert_eq!(cli.client_id(), id);
    }
    cli.disconnect(None)?;
    Ok(())
}
```

## The Client's Half of the Session

The client keeps its own half of the session, the QoS 1 and QoS 2 messages still being exchanged with the server, by the same rules as the server, and follows what the server says:

- When the next connection **resumes the session**, the client sends its unacknowledged publishes again, in their original order, flagged as duplicates, and finishes the QoS 2 exchanges the server is waiting on. Their tokens complete as the server acknowledges them.
- When the next connection **does not resume it**, because the client asked for a clean start, or the server answered `session_present == false`, the client discards its half too, as the specification requires. Each unacknowledged publish then fails its token with `Error::SessionNotResumed`. Whether it reached the server is unknown, so the application decides whether to publish it again.
- When the session **ends with the connection**, a v3 clean session or a v5 session whose expiry is 0 (including one set by the server or the DISCONNECT), the client discards its half as the connection closes, and those tokens fail at once rather than waiting for a reconnect.

A subscribe or unsubscribe still waiting for its acknowledgement when the connection drops is not part of the session, and is sent again on the next connection either way.

All of this lives in memory, so by default it ends when the program does. For a durable client to keep its half across a restart, and so match a server session that does, it needs a persistence store and `restore_messages(true)`, both in the create options; see [Persistence and Offline Buffering](persistence.md). A clean start removes the stored session from the store too.

The client's persistence and the server's session are independent: the store keeps the client's messages so they can be sent again, but only the server decides whether the session, with its subscriptions and queued messages, still exists. Check `session_present`.

## Differences From v1.x

- In v1.x, calling `clean_start()`, or setting connect properties, switched the connect options to MQTT v5, and `clean_session()` switched them to v3. Neither does now: choose the version with `ConnectOptionsBuilder::new_v3()`, `new_v5()`, or `with_mqtt_version()`. `clean_session()` and `clean_start()` set the same flag, and the getters `ConnectOptions::clean_session()` and `clean_start()` report it only for their own version.
- v0.14.2 turned a v3 persistent session into a v5 one by itself: for a client created for v5, connect options that chose no version and set `clean_session(false)` were sent as `clean_start(false)` with a session expiry of `0xFFFF_FFFF`, unless one was set. v2 does not, so in v5 `clean_session(false)` alone gives a session that ends with the connection, as the specification says. Add `session_expiry_interval(u32::MAX)` to keep the old behaviour.
- The `session_expiry`, `session_expiry_interval`, `session_expiry_minutes`, `session_expiry_hours`, and `session_expiry_days` setters are new, on both the connect and the disconnect options, as is `ConnectResponse::session_expiry()`.
- A DISCONNECT that would lengthen a session the CONNECT gave an expiry of 0 is refused by `disconnect()`, with `Error::InvalidArgument`, rather than being sent for the server to reject.
- When a session isn't resumed, the client's unacknowledged publishes fail with `Error::SessionNotResumed`, rather than being sent again into a session the server no longer has.
