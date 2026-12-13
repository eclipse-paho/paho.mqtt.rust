# Paho MQTT persistence log: file format

**Format version 1.**

This is the on-disk format of the Paho MQTT persistence log. It is an append-only file that holds a client's persisted entries, such as messages in flight, as a sequence of checksummed records. It is written by `LogPersistence` in the Paho MQTT Rust client (`src/persistence/log.rs`), the store behind `PersistenceType::File`. The document is meant to be enough to read and write a compatible log in any language, and the test vector at the end lets an implementation check that.

The format says nothing about what the entries mean. Keys and values are bytes to it, and each client library decides its own; see [Entries](#entries).

The key words "must", "must not", "should", and "may" are used in the sense of RFC 2119. Sections marked *informative* describe what the Rust implementation does, and are not required for compatibility.

## Files

A store is a directory holding up to three files:

| File | Purpose |
|---|---|
| `store.log` | The log. |
| `store.lock` | Locked by the process using the store; see [Locking](#locking). Its contents are unused. |
| `store.log.new` | A replacement log being written; see [Replacing the log](#replacing-the-log). |

How the directory is named and where it is placed is up to the client library, not part of this format. Other files in the directory are not part of the log.

## Byte order and types

All integers are unsigned and little-endian. `u8`, `u16`, and `u32` are 1, 2, and 4 bytes. Offsets are counted in bytes from the start of `store.log`.

## Header

The first 16 bytes:

| Offset | Size | Field | Value |
|---:|---:|---|---|
| 0 | 8 | magic | `50 41 48 4f 4c 4f 47 00` (`"PAHOLOG\0"`) |
| 8 | 2 | version | `u16`, 1 for this format |
| 10 | 6 | reserved | zeros |

- A writer must write the reserved bytes as zeros. A reader must ignore them.
- A file shorter than 16 bytes, or whose first 16 bytes are all zero, is a log that was never initialized, such as one left by a crash while it was being created. A store may initialize it as new, which loses nothing, since there were no records to lose.
- A file whose magic is anything else is not a log. A store must refuse to open it, and must not overwrite it.
- A version greater than the reader's must make the store refuse to open the log.

## Records

Records start at offset 16 and follow each other with no padding.

| Offset in record | Size | Field |
|---:|---:|---|
| 0 | 4 | checksum, `u32` |
| 4 | 4 | length, `u32` |
| 8 | 1 | kind, `u8` |
| 9 | 2 | key length, `u16` |
| 11 | key length | key, UTF-8 |
| 11 + key length | the rest | data |

- **length** counts everything after it: the kind (1), the key length (2), the key, and the data. So `length = 3 + key length + data length`, and a record takes `8 + length` bytes.
- **Limits:** a key is at most 65,535 bytes. Data is at most 268,435,524 bytes: the largest MQTT packet (268,435,455 bytes of remaining length, plus 5 bytes of fixed header) plus 64 bytes that a client may store after it. A writer must not write a larger record. A reader must treat a length greater than `3 + 65,535 + 268,435,524` as the end of the log.
- After the last record, the rest of the file should be zeros. A length of zero cannot be a record, since every record is at least 3, so zeros end the log.

### Checksum

The checksum is the CRC-32 used by zlib, Ethernet, and PNG:

| Parameter | Value |
|---|---|
| width | 32 bits |
| polynomial | `0x04C11DB7`, processed reflected (`0xEDB88320`) |
| initial value | `0xFFFFFFFF` |
| input and output reflected | yes |
| final XOR | `0xFFFFFFFF` |
| check value of the ASCII string `123456789` | `0xCBF43926` |

It is computed over, in order:

1. the previous record's checksum, as 4 little-endian bytes. For the first record after the header, this is 4 zero bytes;
2. this record from its length field to its end: length, kind, key length, key, and data.

The checksums form a **chain**: a record is valid only after the record it was written after. That is what lets a reader tell the end of the log from records left in the file by earlier use of the same space; see [Why the chain and the salt](#why-the-chain-and-the-salt).

### Kinds

| Kind | Name | Key | Data | Meaning |
|---:|---|---|---|---|
| 1 | `START` | empty | 8 bytes of salt | Begins a run of records; changes nothing |
| 2 | `PUT` | the entry's key | the entry's value | Sets the key to the value, replacing any earlier value |
| 3 | `REMOVE` | the entry's key | empty | Removes the key; removing a key that isn't there does nothing |

- A writer must write `START` with an empty key and exactly 8 bytes of data, and `REMOVE` with no data. A reader must ignore a `START`'s key and data and a `REMOVE`'s data.
- Kinds 0 and 4 to 255 are reserved. A reader that meets a record of a kind it doesn't know, *whose checksum is valid*, must refuse to open the log, rather than stop there or skip it. The record was written by a newer implementation, and what follows may depend on it. A record whose checksum isn't valid is the end of the log, whatever its kind.

## Reading

To open a log, read the header as above, then the records:

```text
chain = 0
at = 16
loop:
    if at + 8 > file length: stop
    checksum, length = u32 at `at`, u32 at `at + 4`
    if length < 3 or length > 3 + 65535 + 268435524: stop
    if at + 8 + length > file length: stop
    if CRC-32(chain as 4 LE bytes ++ bytes[at + 4 .. at + 8 + length]) != checksum: stop
    kind, key length = u8 at `at + 8`, u16 at `at + 9`
    if 3 + key length > length: stop
    if the key is not valid UTF-8: stop
    if kind is not START, PUT, or REMOVE: refuse to open the log
    apply the record: PUT sets the key, REMOVE removes it, START does nothing
    chain = checksum
    at = at + 8 + length
end = at
```

- The entries are the result of applying the records in order. The **end** of the log is `end`, where the next record is to be written, with `chain` as its predecessor's checksum.
- Whatever lies from `end` on (zeros, a record torn by a crash, or records left from earlier use of the space) is not part of the log. A reader must not try to read past it.
- A reader should keep, for each live key, where its value is in the file, rather than the value itself, and read it on demand.

## Writing

These rules keep a log readable after a crash at any point, and keep earlier use of the space from coming back. A writer must follow them.

1. **Append only.** Records are written only at the end of the log, never over a record that is part of it. Several records may go in one write.
2. **Start every run with a `START`.** The first record written at an offset, after the log is opened, after it is [restarted](#restarting), and after a write fails, must be a `START`. It must carry a salt that is new to this log, from a random source, or from a mix of the time, the process, and a counter. It doesn't need to be secret, only different from every salt written before in the same file.
3. **Chain from the end.** The first record of a run is chained from the checksum of the last valid record, or from 0 if it goes right after the header.
4. **After a failed write**, the end of the log is where it was before the write. The next write starts there, with a `START`, over whatever the failed write left.

### Restarting

When the log holds no live entries, a writer may start it again from the beginning: the next write goes at offset 16, chained from 0, beginning with a `START`. That keeps the log from growing with the history of a store that empties regularly, and it rewrites the same blocks of the file, which suits flash storage. Everything after the new records becomes stale, and the chain and the new salt make sure it stays out of the log.

To make a restart take effect on the disk at once, for instance so that entries cleared on a clean start can't come back after a crash, write the `START` immediately rather than with the next entry.

### Replacing the log

To compact the log, grow it, or shrink it, a writer builds a new log and puts it in place of the old one:

1. Write the header and the new records to `store.log.new`: a `START`, chained from 0 at offset 16, then a `PUT` for each live entry. Fill the rest of the file to its new size with zeros.
2. Flush `store.log.new` to the disk.
3. Close `store.log`, and rename `store.log.new` over it. On Windows, a file can't be replaced by a rename while it is open, so close it first on every platform.
4. On POSIX systems, flush the directory, so that the rename survives a power loss.
5. Reopen `store.log`.

A crash before step 3 completes leaves the old log whole. When a store is opened, it must delete any `store.log.new` it finds, since it is a replacement that never took place.

### Preallocation *(informative)*

The Rust implementation creates the log at a fixed size (256 KiB by default) by writing zeros, so that appending doesn't change the file's size and needs no update to the file system's metadata. When a write doesn't fit, it replaces the log: with one of the same size if the live entries fill less than half the file, otherwise with one twice the size, doubling until the write fits. When the log empties after growing, it is replaced with one of the initial size. None of this is required. A log may also be written without preallocation and extended by each append; the reader only needs the file to end, or to have zeros, after the last record.

### Durability *(informative)*

The format makes no demand on flushing. The Rust implementation has two modes:

- **Buffered:** records are written to the operating system and not flushed. They survive the process dying, but not a power loss.
- **Durable:** each write of records is flushed (`fdatasync`, `FlushFileBuffers`) before the entries in it are reported stored. Puts issued together share one write and one flush.

If a flush fails, the operating system may have discarded the pages it couldn't write, and a second flush may report success without writing them. The Rust implementation never retries. It writes the live entries into a new log, as in [Replacing the log](#replacing-the-log), using data it holds in memory for the batch whose flush failed. If that fails too, it refuses all writes until the store is opened again.

### Held removals *(informative)*

A `REMOVE` doesn't have to be written at once. The Rust implementation holds removals back and writes them before the next `PUT` in the same write, when the store is closed, or once 64 are waiting, and never flushes them on their own. A crash can then bring back entries whose removal wasn't written. For the Rust client these are messages already acknowledged, which it may send again. A client library that holds removals must make sure that its own entries can come back harmlessly.

## Locking

A store must be used by one process at a time. The process using it holds an exclusive lock on `store.lock`, taken without waiting, from when it opens the store until it is done with it:

- POSIX: `flock(fd, LOCK_EX | LOCK_NB)`.
- Windows: `LockFileEx` with `LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY`.

If the lock is held by another process, the store must refuse to open. If the file system doesn't support locking, as with some network file systems, a store may carry on without the lock, and should warn that nothing stops a second process.

A tool that only reads the log, such as a dump tool, may read it without the lock. What it shows may then be cut short by a write in progress.

## Versions and compatibility

- The version changes only for a change that an existing reader would misread: the header, the record layout, the checksum, or the meaning of an existing kind. A reader refuses a log with a greater version.
- A new kind of record doesn't need a new version. An older reader refuses a log that contains it, by the rule in [Kinds](#kinds), so a writer should write a new kind only when the feature that needs it is in use.
- A writer must never write a lower version than the one in the header of a log it appends to.

## Entries

*(Informative.)* What keys and values mean is up to the client library. A log written by one library is not expected to be usable as a session store by another.

The Paho MQTT Rust client writes:

| Key | Value |
|---|---|
| `s{id}` (e.g. `s17`) | An outbound QoS 1 or QoS 2 message with packet identifier `id`: the MQTT PUBLISH packet, or the PUBREL once the PUBREC has come, encoded for the connection's protocol version, followed by its place in the re-send order as an 8-byte big-endian integer |
| `r{id}` | An inbound QoS 2 message awaiting its PUBREL: the MQTT PUBLISH packet, encoded for the connection's protocol version |
| `q{n}` (e.g. `q4`) | A publish taken on but not yet sent: buffered while disconnected, or waiting for room in the in-flight window. A format byte (1), the QoS (0, 1 or 2), then the message as an MQTT v5 PUBLISH encoded at QoS 0, with no packet identifier, whatever the connection's protocol version. `n` is its place in the send order, in decimal with no leading zeros |

When a `q{n}` message is sent, its `s{id}` entry is written first, with `n` as its order, and `q{n}` is removed after. A crash in between leaves both, and a restore drops any `q{n}` whose `n` an `s{id}` entry carries. This relies on the store applying a client's writes in the order they were made, which this format does.

`paho_dump_store`, built with the `utils` feature, prints a log's records and decodes these entries.

## Why the chain and the salt

*(Informative.)* A log reuses its space, by restarting at offset 16 and by preallocation, so the file can hold old records past the end of the log, and some of them may be whole and have valid checksums of their own. A reader must not take them for part of the log.

- **The chain** makes a record valid only after its own predecessor. A new record written over the start of old ones ends with a different checksum from the record the old ones followed, so the first old record left after it fails to verify.
- **The salt** handles the case the chain alone misses: a writer that writes the very same records again, byte for byte, such as the same key and value after a restart. Without it, the new records would end with the same checksum as the old ones, and the old records after them would verify. Starting each run with a fresh salt changes every checksum in it.

## Test vector

A store created with an initial size of 4,096 bytes, whose `START` uses the salt `ef cd ab 89 67 45 23 01`, then given:

1. `PUT` `s1` = `hello`
2. `PUT` `r2` = `01 02`
3. `REMOVE` `s1`, held back by the Rust implementation and written with the next put
4. `PUT` `s3` = `abc`

contains these 97 bytes, followed by zeros to 4,096 bytes:

| Offset | Bytes (hex) | Record | Checksum |
|---:|---|---|---|
| 0 | `5041484f4c4f47000100000000000000` | header, version 1 | |
| 16 | `7f8d6be40b000000010000efcdab8967452301` | `START`, salt | `e46b8d7f` |
| 35 | `938cc10f0a000000020200733168656c6c6f` | `PUT` `s1` = `hello` | `0fc18c93` |
| 53 | `c82688350700000002020072320102` | `PUT` `r2` = `01 02` | `358826c8` |
| 68 | `f61f960e050000000302007331` | `REMOVE` `s1` | `0e961ff6` |
| 81 | `2c81818e080000000202007333616263` | `PUT` `s3` = `abc` | `8e81812c` |

The live entries are `r2` = `01 02` and `s3` = `abc`, and the end of the log is 97. The Rust implementation's `test_format_vector` checks that it writes exactly these bytes.
