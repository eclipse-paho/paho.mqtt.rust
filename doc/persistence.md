# Persistence and Offline Buffering

This document explains how the Paho MQTT Rust client keeps messages that have not yet been delivered: in memory while the program runs, and in a persistence store so that they survive a restart. It lists every option that affects this, where each one is set, what it does, and its default.

## Contents

- [Summary](#summary)
- [Persistence State](#persistence-state)
- [Options at a Glance](#options-at-a-glance)
- [Choosing a Store](#choosing-a-store)
- [Create Options](#create-options)
- [Connect Options](#connect-options)
- [Options on the Store Types](#options-on-the-store-types)
- [The Life of a Stored Message](#the-life-of-a-stored-message)
- [Restoring After a Restart](#restoring-after-a-restart)
- [Writing Your Own Store](#writing-your-own-store)
- [Inspecting a Store](#inspecting-a-store)
- [Differences From v1.x](#differences-from-v1x)

## Summary

To have QoS 1 and QoS 2 messages, and messages published while offline, survive the program stopping and starting again:

```rust
use paho_mqtt as mqtt;
use std::time::Duration;

let cli = mqtt::CreateOptionsBuilder::new()
    .server_uri("tcp://localhost:1883")
    .client_id("my-device-17")            // required for file persistence
    .persistence("/var/lib/my-app/mqtt")  // a directory: file persistence
    .send_while_disconnected(true)        // buffer publishes while offline
    .restore_messages(true)               // send what an earlier run left
    .create_async_client()?;

let mut props = mqtt::Properties::new();
props.push(mqtt::Property::SessionExpiryInterval(3600));

let opts = mqtt::ConnectOptionsBuilder::new_v5()
    .clean_start(false)                   // resume the session
    .properties(props)                    // and keep it for an hour
    .automatic_reconnect(Duration::from_secs(1), Duration::from_secs(60))
    .finalize();

cli.connect(opts).wait()?;
```

Each line matters:

- **A store** (`persistence`) is what carries messages across a restart. Without one, they are kept in memory only.
- **`restore_messages(true)`** is needed for the store to be read back after a restart. It is off by default, and then a restart discards the store's contents.
- **A session that outlives the connection** (`clean_start(false)` with a non-zero Session Expiry Interval on v5, or `clean_session(false)` on v3) is needed for in-flight messages to be completed after a reconnect or a restart. Publishes that were never sent don't need it.
- **`send_while_disconnected(true)`** lets the application publish while there is no connection. Without it such a publish fails with `Error::Disconnected`.

## Persistence State

The client keeps three kinds of message state.

| What | In memory | In the store, as |
|---|---|---|
| **Outbound in-flight messages**: QoS 1 and QoS 2 publishes that have been sent and not yet completed by PUBACK or PUBCOMP | Always | `s{id}`, where `id` is the packet identifier. Holds the PUBLISH, or, once the server has sent PUBREC, the PUBREL that completes it, followed by the message's place in the send order |
| **Inbound QoS 2 messages** that have been received and PUBREC'd but not yet released by the server's PUBREL | Always | `r{id}`. Holds the PUBLISH |
| **Unsent publishes**: messages the application has published that the client has taken on but not yet sent. They wait in the offline buffer while there is no connection, or, while connected, for room in the in-flight window | Always | `q{n}`, where `n` is the message's place in the send order. Holds the QoS and the message |

**In memory**, this state belongs to the client, not to one connection. In-flight messages survive a dropped connection and are re-sent, with DUP set, when the next connection resumes the session. That holds with or without a persistence store.

**In the store**, the state is mirrored as it changes, so that a later run of the program can carry on where this one stopped. A message is written to the store before it goes on the wire. When a stored publish is sent, its `s{id}` entry is written first and its `q{n}` entry removed after. Entries are removed when the message completes.

QoS 0 messages that have been sent are never stored, since there is nothing to acknowledge and so nothing to recover. QoS 0 messages buffered while offline are stored by default; see [`persist_qos0`](#persist_qos0).

## Options at a Glance

| Option | Set on | Default | Summary |
|---|---|---|---|
| [`persistence`](#persistence) / [`user_persistence`](#user_persistence) | `CreateOptionsBuilder` | `PersistenceType::None` | The store: none, files in a directory, or one of your own |
| [`persistence_durability`](#persistence_durability) | `CreateOptionsBuilder` | `Durability::Buffered` | Whether file stores flush each write to the disk |
| [`restore_messages`](#restore_messages) | `CreateOptionsBuilder` | `false` | Read the store back after a restart, or clear it |
| [`persist_qos0`](#persist_qos0) | `CreateOptionsBuilder` | `true` | Store QoS 0 publishes buffered while offline |
| [`persist_timeout`](#persist_timeout) | `CreateOptionsBuilder` | 30 s | How long to wait for a store before giving up on the connection |
| [`send_while_disconnected`](#send_while_disconnected) | `CreateOptionsBuilder` | `false` | Buffer publishes made while disconnected, after the first connection |
| [`allow_disconnected_send_at_anytime`](#allow_disconnected_send_at_anytime) | `CreateOptionsBuilder` | `false` | Buffer publishes made before the first connection, too |
| [`max_buffered_messages`](#max_buffered_messages) | `CreateOptionsBuilder` | 100 | Most publishes held in the offline buffer |
| [`delete_oldest_messages`](#delete_oldest_messages) | `CreateOptionsBuilder` | `false` | When the buffer is full, drop the oldest instead of refusing the newest |
| [`client_id`](#client_id-and-server_uri) | `CreateOptionsBuilder` | empty | Names the store; required for file persistence |
| [`server_uri`](#client_id-and-server_uri) | `CreateOptionsBuilder` | empty | Names the store, with the client ID |
| [`clean_start` / `clean_session`](#clean_start-and-clean_session) | `ConnectOptionsBuilder` | `true` | Start a new session, or resume the old one |
| [Session Expiry Interval](#session-expiry-interval) | `ConnectOptionsBuilder::properties` (v5) | 0 | How long the session outlives the connection |
| [`max_inflight`](#max_inflight) | `ConnectOptionsBuilder` | 65 535 | Most QoS 1 and QoS 2 publishes in flight at once |
| [`automatic_reconnect`](#automatic_reconnect) | `ConnectOptionsBuilder` | off | Reconnect after a lost connection |
| [`with_initial_size`, `with_max_size`](#logpersistence) | `LogPersistence` | 256 KiB, unlimited | The size of the log file |

Every `CreateOptionsBuilder` setter has a matching public field on `CreateOptions`, named as in the table under [Create Options](#create-options).

## Choosing a Store

| Store | How to get it | Survives a restart | Notes |
|---|---|---|---|
| None | the default | No | In-flight messages still survive a dropped connection, in memory |
| `LogPersistence` | `.persistence(PersistenceType::File)` or `.persistence(dir)` | Yes | One append-only log file per client. Fast: a burst of publishes costs one write. The recommended store |
| `FilePersistence` | `.user_persistence(FilePersistence::new(dir))` | Yes | One file per entry, so the entries can be looked at with `ls`. Much slower than the log |
| `MemPersistence` | `.persistence(MemPersistence::new())` | No | A `HashMap`. For tests, and for code that wants the bookkeeping without a file system |
| Your own | `.user_persistence(store)` | If you make it so | Anything that implements `ClientPersistence`; see [Writing Your Own Store](#writing-your-own-store) |

The file stores keep each client's data in its own directory under the base directory, named `<client_id>-<server_uri>-<hash>`. The client ID and URI are made safe for a path and shortened if long, so that a person can tell the stores apart; the hash, of the two exactly as given, is what keeps them apart. A `LogPersistence` keeps its log in `store.log` in that directory, beside a lock file, `store.lock`. If it finds `FilePersistence` entries in the directory when it is opened, it moves them into the log, so switching from one to the other loses nothing.

A store can be used by one process at a time. `LogPersistence` takes an advisory lock on `store.lock` when it is opened and holds it until it is dropped; a second process that opens the same store fails with `Error::Persistence`. Some network file systems don't support these locks.

## Create Options

These are set with `CreateOptionsBuilder` when the client is made, and can't be changed afterwards.

### `persistence`

```rust
fn persistence<P: Into<PersistenceType>>(self, persist: P) -> Self
```

Field: `CreateOptions::persistence`. Default: `PersistenceType::None`.

Chooses the store:

- `PersistenceType::None`: no store. Messages are kept in memory only, and are lost when the program stops.
- `PersistenceType::File`: a `LogPersistence` in the current working directory.
- `PersistenceType::FilePath(dir)`: a `LogPersistence` under `dir`. A string, `String`, `OsString`, `Path`, or `PathBuf` converts to this, so `.persistence("/var/lib/app")` works.
- `PersistenceType::User(store)`: a store of your own; [`user_persistence`](#user_persistence) is the easier way to set it. A `MemPersistence` converts to this, so `.persistence(MemPersistence::new())` works.

`File` and `FilePath` need a client ID: creating a client with either and an empty ID fails with `Error::InvalidArgument`. The ID names the store, and a client without one never resumes a session, so there would be nothing worth keeping.

### `user_persistence`

```rust
fn user_persistence<T: ClientPersistence + 'static>(self, persistence: T) -> Self
```

Field: `CreateOptions::persistence`, as `PersistenceType::User`.

Uses `persistence`, any `ClientPersistence`, as the store. This is how to use a `FilePersistence`, a `LogPersistence` with sizes other than the defaults, or a store of your own:

```rust
let store = mqtt::LogPersistence::new("/var/lib/app/mqtt")
    .with_initial_size(64 * 1024)
    .with_max_size(64 * 1024 * 1024)
    .with_durability(mqtt::Durability::Durable);

let cli = mqtt::CreateOptionsBuilder::new()
    .server_uri("tcp://localhost:1883")
    .client_id("my-device-17")
    .user_persistence(store)
    .create_async_client()?;
```

A store given this way does not take [`persistence_durability`](#persistence_durability); set it on the store itself.

### `persistence_durability`

```rust
fn persistence_durability(self, durability: Durability) -> Self
```

Field: `CreateOptions::persistence_durability`. Default: `Durability::Buffered`.

How far the file store goes to keep a message before the client sends it:

- `Durability::Buffered`: each entry is written, and left in the operating system's file cache. It survives the process crashing or being killed, but not a power loss or a kernel crash.
- `Durability::Durable`: each write is also flushed to the disk, so it survives a power loss too. A flush can take milliseconds, and a publish waits for its flush before it goes on the wire. Messages stored together share one flush, so publishing several before waiting for any is much faster than one at a time.

It applies to `PersistenceType::File` and `FilePath`. A store passed to `user_persistence` decides its own durability. `Durability` is `#[non_exhaustive]`: more levels may be added.

### `restore_messages`

```rust
fn restore_messages(self, restore: bool) -> Self
```

Field: `CreateOptions::restore_msgs`. Default: **`false`**.

Whether what an earlier run of the program left in the store is used.

The store is opened by the client's first connect attempt, before anything goes to the server, and stays open until the client is dropped. With `restore_messages(true)`, that first attempt reads it back:

- Unsent publishes are sent once the client connects, in the order they were made, after any restored in-flight messages and ahead of anything published in this run.
- Unless the connection starts clean, in-flight messages are restored into the session: re-sent, with DUP set, if the server resumes it, or failed if it doesn't. See [Restoring After a Restart](#restoring-after-a-restart).

A store that can't be listed fails the connect with `Error::Persistence`, before the server hears anything, since going on would treat a store that holds messages as an empty one. The messages are still there once the store is fixed. An entry that can't be used, such as a corrupt one or one this client didn't write, costs only itself: it is logged as a warning, with the reason, and skipped.

With `restore_messages(false)`, the first connect attempt clears the store instead, so **a restart discards whatever was stored**, unsent publishes included. A store that can't be cleared is logged and left unread, and the connect carries on; this is the way to connect past a broken store.

v1.x restored by default. Here it is a choice to make, because messages from an earlier run reaching a broker, perhaps long after they were made, should not come as a surprise.

### `persist_qos0`

```rust
fn persist_qos0(self, persist: bool) -> Self
```

Field: `CreateOptions::persist_qos0`. Default: `true`.

Whether QoS 0 publishes buffered while disconnected are written to the store, as QoS 1 and QoS 2 ones always are. With it off they are held in memory only, and lost if the program stops before they are sent.

It does not decide whether a QoS 0 publish made while disconnected is buffered. With [`send_while_disconnected`](#send_while_disconnected) on, it is buffered either way. QoS 0 messages that have been sent are never stored.

### `persist_timeout`

```rust
fn persist_timeout(self, timeout: Duration) -> Self
```

Field: `CreateOptions::persist_timeout`. Default: 30 seconds. Zero means wait forever.

How long the client waits for the store before giving up on the connection.

A message is stored before it goes on the wire, so a store that stops answering would otherwise stop the session silently. Instead, the session ends with `Error::Persistence` and, with [`automatic_reconnect`](#automatic_reconnect), reconnects as it would for a broker that stopped answering. The same limit applies to opening the store and reading it back or clearing it, at the first connect attempt; a `disconnect()` made meanwhile is answered at once.

A store that can block, which is any store unless it says otherwise (see [Writing Your Own Store](#writing-your-own-store)), runs on a thread of its own, so a slow disk never holds up the client's event loop.

### `send_while_disconnected`

```rust
fn send_while_disconnected(self, on: bool) -> Self
```

Field: `CreateOptions::send_while_disconnected`. Default: `false`.

Whether a publish made while the client is not connected is buffered, to be sent when it next connects. Without it, such a publish fails with `Error::Disconnected`.

It applies once the client has connected successfully at least once. To buffer before that as well, see [`allow_disconnected_send_at_anytime`](#allow_disconnected_send_at_anytime). Subscribes and unsubscribes are never buffered: made while disconnected, they fail with `Error::Disconnected`.

A buffered publish's token completes when the message has been sent and, for QoS 1 and QoS 2, acknowledged. Buffered publishes are sent in the order they were made, after any in-flight messages the resumed session re-sends.

With a store, each buffered publish is written to it as it is buffered; see [`persist_qos0`](#persist_qos0) for QoS 0. If the program stops, the tokens fail with `Error::Disconnected`, but the messages stay in the store, and a later run with [`restore_messages`](#restore_messages) on sends them.

A publish made while a `disconnect()` is waiting for in-flight messages to complete follows the same rules.

### `allow_disconnected_send_at_anytime`

```rust
fn allow_disconnected_send_at_anytime(self, allow: bool) -> Self
```

Field: `CreateOptions::allow_send_any_time`. Default: `false`.

Buffers publishes made while disconnected even before the client's first successful connection, which [`send_while_disconnected`](#send_while_disconnected) alone does not. Buffered publishes are written to the store once it is open, which happens at the first connect attempt, whether or not that attempt reaches a server.

### `max_buffered_messages`

```rust
fn max_buffered_messages(self, n: usize) -> Self
```

Field: `CreateOptions::max_buffered_msgs`. Default: 100.

The most publishes the offline buffer holds. Once it is full, a new publish is refused, its token failing with `Error::Disconnected`, unless [`delete_oldest_messages`](#delete_oldest_messages) is on.

The value is kept as given. 0 buffers nothing: a publish made while disconnected fails at once with `Error::Disconnected`, whatever `send_while_disconnected` and `allow_disconnected_send_at_anytime` say, and whichever order they were set in. (v1.x raised a value below 4 to 4, which the C library needed even while connected, and turned `send_while_disconnected` off for 0.)

Publishes waiting for room in the in-flight window while connected (see [`max_inflight`](#max_inflight)) are not counted against it. When a connection ends, those waiting go back into the offline buffer, ahead of anything buffered since, and the limit then applies to them as well.

Publishes restored from the store after a restart are all kept, even past the limit, which may have been lowered since they were stored; a warning says so. New publishes made while disconnected are then refused until the buffer is back under the limit.

### `delete_oldest_messages`

```rust
fn delete_oldest_messages(self, delete_oldest: bool) -> Self
```

Field: `CreateOptions::delete_oldest`. Default: `false`.

When the offline buffer is full, drop the oldest buffered publish to make room for the new one, rather than refusing the new one. The dropped publish's token fails with `Error::Disconnected`, and its entry is removed from the store.

### `client_id` and `server_uri`

Fields: `CreateOptions::client_id`, `CreateOptions::server_uri`. Defaults: empty.

Together they name the store: the file stores' directory, and the arguments to `ClientPersistence::open` for any store. The store is always opened under the URI the client was created with, even when the connect options list several servers, since the session, and so the stored messages, goes with the client from one server to the next.

Two clients must not share a client ID and server URI if either has a store; they would restore and send each other's messages. `LogPersistence` refuses a second process outright (see [Choosing a Store](#choosing-a-store)).

## Connect Options

These are set with `ConnectOptionsBuilder` and passed to each `connect()`. They decide whether the **session**, and so the in-flight messages, survives from one connection to the next. They don't affect unsent publishes, which are new messages to any session. [Persistent Server Sessions](persistent-server-sessions.md) explains these settings from the server's side: what the broker keeps, the combinations on v5, and how a `disconnect()` changes the expiry.

### `clean_start` and `clean_session`

```rust
fn clean_start(&mut self, clean: bool) -> &mut Self
fn clean_session(&mut self, clean: bool) -> &mut Self
```

Field: `ConnectOptions::clean_start`. Default: `true`.

v5 calls the flag Clean Start and v3 calls it Clean Session; the two setters write the same field, and neither changes the protocol version.

- `true`: the server discards any session it held for this client, and the client does the same with its half. In-flight messages from the earlier session fail with `Error::SessionNotResumed`; their store entries, and any an earlier run left (when restoring), are removed. Unsent publishes are kept and sent.
- `false`: the client asks to resume the session. Whether it is resumed is the server's answer, `ConnectResponse::session_present`. If it is, in-flight messages are re-sent: a PUBLISH with DUP set if it was never acknowledged, or the PUBREL for a QoS 2 message the server has already received. If it isn't, they fail with `Error::SessionNotResumed`, since re-sending them into a session the server says doesn't exist could duplicate a QoS 2 message. Publish them again if they must be delivered.

### Session Expiry Interval

```rust
let mut props = mqtt::Properties::new();
props.push(mqtt::Property::SessionExpiryInterval(3600));
builder.properties(props);
```

Set as a property in `ConnectOptions::props`, on v5 only. Default: 0.

How long, in seconds, the session outlives the connection; `0xFFFFFFFF` means it never expires. With the default of 0, the session ends when the connection closes, so `clean_start(false)` alone resumes nothing. The client keeps its half of the session by the same rule: when a connection closes with the interval at 0, its in-flight QoS 1 and QoS 2 publishes fail with `Error::SessionNotResumed`, and their store entries are removed.

On v3, `clean_session(false)` is enough: the session outlives the connection until the client next connects with a clean session.

A `disconnect()` can change the interval, through `DisconnectOptions::props`, but can't make a session that was set up with 0 outlive the connection.

[Persistent Server Sessions](persistent-server-sessions.md) has the details: the `session_expiry` setters on `ConnectOptionsBuilder` and `DisconnectOptionsBuilder`, an expiry the server replaces in its CONNACK, and how leaving the property out differs from setting 0.

### `max_inflight`

```rust
fn max_inflight(&mut self, max_inflight: u16) -> &mut Self
```

Field: `ConnectOptions::max_inflight`. Default: 65 535; 0 means the same.

The most QoS 1 and QoS 2 publishes in flight at once. On v5 the server's Receive Maximum narrows it further. Publishes past the limit wait in the client, in order, and go out as acknowledgements make room. While they wait they are stored as unsent publishes, so a restart doesn't lose them.

### `automatic_reconnect`

```rust
fn automatic_reconnect(&mut self, min_retry_interval: Duration, max_retry_interval: Duration) -> &mut Self
```

Default: off.

With it on, a lost connection is retried, with the delay doubling from the minimum up to the maximum, and the session is carried into the new connection. Without it, the client waits for the application to call `connect()` again; the session is carried into that connection in the same way.

## Options on the Store Types

### `LogPersistence`

The store behind `PersistenceType::File` and `FilePath`. To change these settings, make one yourself and pass it to [`user_persistence`](#user_persistence).

| Method | Default | What it does |
|---|---|---|
| `LogPersistence::new(base_dir)` | | The store, under `base_dir`. Nothing is created until it is opened |
| `with_durability(Durability)` | `Buffered` | As [`persistence_durability`](#persistence_durability) |
| `with_initial_size(bytes)` | 256 KiB, at least 4 KiB | The size the log file is created at, and shrinks back to after growing |
| `with_max_size(bytes)` | unlimited | The largest the log may grow. A message that would take it past this is not stored, and the store reports `Error::Persistence` |

The log file is preallocated, so that writes don't have to grow it. It starts again from the beginning whenever nothing is stored, which is the usual state between bursts. When it fills, the entries still stored are copied into a new file, twice the size if they take up more than half of the old one.

The removal of a completed message isn't written at once, but with the next message stored, when the store is closed, or once 64 are waiting. If the process dies first, those messages come back after a restart and are sent again: a QoS 1 message may then be delivered twice, which QoS 1 allows, and a QoS 2 message, by then only a PUBREL, takes no harm.

The file format is specified in [`persistence-log-format.md`](persistence-log-format.md).

### `FilePersistence`

| Method | Default | What it does |
|---|---|---|
| `FilePersistence::new(base_dir)` | | The store, under `base_dir` |
| `with_durability(Durability)` | `Buffered` | As [`persistence_durability`](#persistence_durability). `Durable` also flushes the directory after each write, on Unix |

Each entry is a file named after its key, written to `<key>.tmp` and renamed into place, so a crash while an entry is written leaves its previous value.

### `MemPersistence`

`MemPersistence::new()` has no options. It keeps entries in a `HashMap`, which goes when the client does.

## The Life of a Stored Message

A QoS 1 publish, with a store, made while connected:

1. If there is room in the in-flight window, it is stored as `s{id}` and then sent. Otherwise it waits, stored as `q{n}`, until an acknowledgement makes room; then it is stored as `s{id}`, `q{n}` is removed, and it is sent.
2. The PUBACK completes its token, and `s{id}` is removed.

A QoS 2 publish goes the same way, except that the PUBREC replaces the PUBLISH in `s{id}` with the PUBREL, and the PUBCOMP completes it.

A publish made while disconnected, with [`send_while_disconnected`](#send_while_disconnected) on, is stored as `q{n}` and waits in the offline buffer. When the client connects, it is sent as above.

An inbound QoS 2 message is stored as `r{id}` before the client answers with PUBREC, and removed once the server's PUBREL has released it to the application and the client has sent PUBCOMP.

If the program stops at any point, what is in the store is what a later run can recover. A message is always in the store under at least one key until it completes. A crash between storing a message as `s{id}` and removing its `q{n}` leaves both; a restore sees that the `s{id}` entry carries the same `n`, and sends the message only once.

## Restoring After a Restart

With [`restore_messages`](#restore_messages) on, the first connect attempt opens the store and reads it:

| Entry | Clean start | Resuming, and the server resumes the session | Resuming, and the server doesn't |
|---|---|---|---|
| `q{n}`, unsent | Sent as a new message | Sent as a new message | Sent as a new message |
| `s{id}`, in flight | Removed | Re-sent, PUBLISH with DUP set or PUBREL | Fails, and is removed |
| `r{id}`, inbound QoS 2 | Removed | Delivered when the server's PUBREL arrives | Removed |

Order on the wire after connecting: first the restored in-flight messages, in the order they were first sent; then the restored unsent publishes, in the order they were made; then whatever the application has published in this run.

No application code holds a token for a restored message, so the client logs each one's outcome: success at debug level, failure as a warning. A summary says how many messages were restored, and how many entries could not be used.

The protocol version of the connection must be able to carry what was stored. A restored unsent publish with MQTT v5 properties fails on a v3 connection, with a warning, as it would if published then.

A publish made just before the client is dropped may not reach the store, because dropping the client can stop its event loop before it has handled the publish. If messages must not be lost on a clean shutdown, call `disconnect()` before dropping the client: commands are handled in order, so the publishes before it have been stored by the time it completes.

## Writing Your Own Store

A store implements `ClientPersistence`:

| Method | Called |
|---|---|
| `open(client_id, server_uri)` | Once, by the first connect attempt; again only if that attempt failed before the store was read. Must be safe to call on a store already open |
| `close()` | When the client stops |
| `put(key, buffers)` | To store an entry; `buffers` are to be concatenated |
| `put_many(items)` | To store several at once. The default calls `put` for each; a store that can do better, such as one write or one transaction, should override it |
| `get(key)` | When restoring |
| `remove(key)` | When a message completes or is dropped |
| `keys()` | When restoring. An error here fails the connect |
| `clear()` | At the first connect attempt, with `restore_messages` off |
| `contains_key(key)` | Not used by the client |
| `is_blocking()` | Once. The default, `true`, runs the store on a thread of its own; return `false` only for a store as quick as a memory write, which then runs on the client's event loop |

The client relies on a store to do its operations in the order they are made, and to give back exactly the bytes it stored. Keys are short ASCII strings; values may be as large as an MQTT packet. A store that returns an error from `put` doesn't stop the client: the message is sent anyway. A panic in a store becomes `Error::Persistence`, and the client and the store carry on.

## Inspecting a Store

`paho_dump_store`, built with the `utils` feature, prints what a `LogPersistence` log holds:

```text
cargo run --features utils --bin paho_dump_store -- [--all] [--v3] <store directory or store.log>
```

It lists the live entries with the packet each holds, decoded as v5, or v3.1.1 with `--v3`. With `--all` it lists every record in the log, including removed and replaced ones, and says why reading stopped where it did. It only reads the file, so it can be run while a client is using the store.

## Differences From v1.x

- **`restore_messages` defaults to `false`**, where v1.x restored by default. An application that relies on messages surviving a restart must turn it on.
- **The default file store is a log**, `LogPersistence`, one file per client, rather than a file per message. `FilePersistence` is still available.
- **The store directory is named differently**: `<client_id>-<server_uri>-<hash>`, where v1.x used `<client_id>-<server_uri>` without the URI's scheme. A store left by v1.x is not read. Let in-flight messages drain before upgrading.
- **Creating a client with file persistence and no client ID fails**, where v1.x silently used no persistence.
- **In-flight messages survive a dropped connection without a store**, in memory, where v1.x needed the store for that.
- **A session the server didn't resume fails its in-flight messages** with `Error::SessionNotResumed`, rather than re-sending them into a session that no longer exists.
