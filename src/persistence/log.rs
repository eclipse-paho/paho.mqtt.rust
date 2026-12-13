// paho-mqtt/src/persistence/log.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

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

//! The log store: every entry of a client in one append-only file.
//!
//! # File format
//!
//! ```text
//! header:  magic "PAHOLOG\0" (8) | version u16 | zeros (6)       16 bytes
//! record:  checksum u32 | length u32 | kind u8 | key length u16 | key | data
//! ```
//!
//! All integers are little-endian. `length` counts everything after it:
//! the kind, the key length, the key, and the data. The rest of the file,
//! up to its preallocated size, is zeros, and a record with a length of
//! zero ends the log.
//!
//! A record's checksum is the CRC-32 of the previous record's checksum
//! (zero for the first record after the header) followed by the record from
//! its length on. Recovery reads records until one doesn't follow: a torn
//! write, or a record left from an earlier use of the same space, is where
//! the log ends. The chaining is what makes the second case safe: a stale
//! record can't follow a new one, because its checksum was computed from a
//! different predecessor.
//!
//! The kinds are [`START`], whose data is a random salt, [`PUT`], and
//! [`REMOVE`]. Each run of records written after the log is opened,
//! restarted, or found damaged begins with a `START`, so that its
//! checksums differ from any earlier run's, even when the program writes
//! the very same records again.
//!
//! A record of a kind this version doesn't know, or a header with a newer
//! version, fails [`open`](ClientPersistence::open) rather than being
//! skipped or misread.
//!
//! The full specification, for other implementations, with a test vector
//! that `test_format_vector` checks this one against, is
//! `doc/persistence-log-format.md`.

use super::{ClientPersistence, Durability, TMP_SUFFIX, store_dir_name, sync_dir};
use crate::error::{Error, Result};
use bytes::Bytes;
use log::{info, warn};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    hash::{BuildHasher, Hasher},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

/// The log, in the client's store directory.
pub(super) const LOG_FILE: &str = "store.log";
/// The lock that keeps a second process out of the store.
pub(super) const LOCK_FILE: &str = "store.lock";
/// A replacement log being written, before it is renamed over the log.
pub(super) const NEW_FILE: &str = "store.log.new";

/// The file names this store uses, which are never entries.
pub(super) fn is_reserved(name: &str) -> bool {
    name == LOG_FILE || name == LOCK_FILE || name == NEW_FILE
}

const MAGIC: [u8; 8] = *b"PAHOLOG\0";
const VERSION: u16 = 1;
const HEADER_LEN: u64 = 16;

/// The checksum and the length.
const REC_HDR: u64 = 8;
/// The kind and the key length.
const BODY_FIXED: u64 = 3;

/// Begins a run of records; its data is a random salt.
const START: u8 = 1;
/// Stores the data under the key, replacing any earlier value.
const PUT: u8 = 2;
/// Removes the key.
const REMOVE: u8 = 3;

/// The largest value: an MQTT packet of the largest size, with room for
/// what the client stores after it.
const MAX_DATA: u64 = 268_435_455 + 5 + 64;

/// Removes held in memory before they are written anyway.
const REMOVES_HELD: usize = 64;

/// The default preallocated size of the log.
pub const DEFAULT_INITIAL_SIZE: u64 = 256 * 1024;

/// The smallest initial size accepted.
const MIN_INITIAL_SIZE: u64 = 4096;

/// The size of a record with a key of `key_len` bytes and `data_len` bytes
/// of data.
fn record_len(key_len: usize, data_len: u64) -> u64 {
    REC_HDR + BODY_FIXED + key_len as u64 + data_len
}

/// A `START` record's size: its data is an 8-byte salt.
const START_LEN: u64 = REC_HDR + BODY_FIXED + 8;

/// Appends a record to `buf`, chained from `chain`, which it moves on to
/// the new record's checksum. Returns the offset in `buf` of the data.
fn push_record(buf: &mut Vec<u8>, chain: &mut u32, kind: u8, key: &str, parts: &[&[u8]]) -> usize {
    let data_len: usize = parts.iter().map(|p| p.len()).sum();
    let len = (BODY_FIXED as usize + key.len() + data_len) as u32;
    let key_len = key.len() as u16;

    let mut h = crc32fast::Hasher::new();
    h.update(&chain.to_le_bytes());
    h.update(&len.to_le_bytes());
    h.update(&[kind]);
    h.update(&key_len.to_le_bytes());
    h.update(key.as_bytes());
    for p in parts {
        h.update(p);
    }
    let crc = h.finalize();

    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&len.to_le_bytes());
    buf.push(kind);
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(key.as_bytes());
    let data_at = buf.len();
    for p in parts {
        buf.extend_from_slice(p);
    }
    *chain = crc;
    data_at
}

/// A fresh salt for a `START` record. It only has to differ from earlier
/// runs', so `std`'s randomly keyed hasher is enough.
fn salt() -> [u8; 8] {
    #[cfg(test)]
    if let Some(salt) = tests::FIXED_SALT.get() {
        return salt;
    }
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    if let Ok(t) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        h.write_u128(t.as_nanos());
    }
    h.finish().to_le_bytes()
}

fn write_at(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(buf)
}

fn read_at(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    f.read_exact(buf)
}

/// Writes zeros from `from` to `to`.
fn zero_fill(file: &File, from: u64, to: u64) -> std::io::Result<()> {
    let zeros = [0u8; 64 * 1024];
    let mut at = from;
    while at < to {
        let n = (to - at).min(zeros.len() as u64) as usize;
        write_at(file, at, &zeros[..n])?;
        at += n as u64;
    }
    Ok(())
}

/// The file header.
fn header() -> [u8; HEADER_LEN as usize] {
    let mut h = [0u8; HEADER_LEN as usize];
    h[..8].copy_from_slice(&MAGIC);
    h[8..10].copy_from_slice(&VERSION.to_le_bytes());
    h
}

fn persistence_err(what: impl Into<String>) -> Error {
    Error::Persistence(what.into())
}

/// Where a live entry's data is in the file.
#[derive(Debug, Clone, Copy)]
struct Entry {
    data_at: u64,
    data_len: u64,
}

/// One record read back from a log.
pub(super) struct Record {
    pub kind: u8,
    pub key: String,
    /// Where its data starts, and how long it is.
    pub data_at: u64,
    pub data_len: u64,
}

/// What reading a log found: its valid records, where they end, and the
/// last one's checksum.
pub(super) struct Scan {
    pub records: Vec<Record>,
    pub end: u64,
    pub chain: u32,
}

/// Reads the records of the log `file`, `len` bytes long, up to the first
/// that is not valid. The header must already have been checked.
///
/// A record of a kind this version doesn't know is an error, not the end
/// of the log: it was written by a newer version, and what follows it
/// can't be understood without it.
pub(super) fn scan(file: &File, len: u64) -> Result<Scan> {
    let mut rd = BufReader::with_capacity(64 * 1024, file);
    rd.seek(SeekFrom::Start(HEADER_LEN))?;
    let mut records = Vec::new();
    let mut at = HEADER_LEN;
    let mut chain = 0u32;
    let mut body = Vec::new();
    loop {
        if at + REC_HDR > len {
            break;
        }
        let mut hdr = [0u8; REC_HDR as usize];
        if rd.read_exact(&mut hdr).is_err() {
            break;
        }
        let crc = u32::from_le_bytes(hdr[..4].try_into().unwrap());
        let body_len = u32::from_le_bytes(hdr[4..].try_into().unwrap()) as u64;
        if body_len < BODY_FIXED
            || body_len > BODY_FIXED + u16::MAX as u64 + MAX_DATA
            || at + REC_HDR + body_len > len
        {
            break;
        }
        body.resize(body_len as usize, 0);
        if rd.read_exact(&mut body).is_err() {
            break;
        }
        let mut h = crc32fast::Hasher::new();
        h.update(&chain.to_le_bytes());
        h.update(&hdr[4..]);
        h.update(&body);
        if h.finalize() != crc {
            break;
        }

        let kind = body[0];
        let key_len = u16::from_le_bytes([body[1], body[2]]) as u64;
        if BODY_FIXED + key_len > body_len {
            break;
        }
        let Ok(key) = std::str::from_utf8(&body[3..3 + key_len as usize]) else {
            break;
        };
        if !matches!(kind, START | PUT | REMOVE) {
            return Err(persistence_err(format!(
                "the log holds a record of kind {kind}, which this version of the \
                 library does not know; it was written by a newer version"
            )));
        }
        let data_at = at + REC_HDR + BODY_FIXED + key_len;
        records.push(Record {
            kind,
            key: key.to_string(),
            data_at,
            data_len: body_len - BODY_FIXED - key_len,
        });
        at += REC_HDR + body_len;
        chain = crc;
    }
    Ok(Scan {
        records,
        end: at,
        chain,
    })
}

/// Checks a log's header: `Ok(true)` for a log this version can read,
/// `Ok(false)` for a file with no header yet (empty, short, or all zeros,
/// as a crash while it was being created leaves it), and an error for
/// anything else.
fn check_header(file: &File, len: u64) -> Result<bool> {
    if len < HEADER_LEN {
        return Ok(false);
    }
    let mut h = [0u8; HEADER_LEN as usize];
    read_at(file, 0, &mut h)?;
    if h.iter().all(|&b| b == 0) {
        return Ok(false);
    }
    if h[..8] != MAGIC {
        return Err(persistence_err(
            "the store's log file is not a Paho MQTT log store",
        ));
    }
    let ver = u16::from_le_bytes([h[8], h[9]]);
    if ver > VERSION {
        return Err(persistence_err(format!(
            "the store's log is format version {ver}, newer than this library's \
             {VERSION}; it was written by a newer version"
        )));
    }
    Ok(true)
}

/// Persistence in an append-only log: one file per client, however many
/// messages are in flight.
///
/// This is the store behind [`PersistenceType::File`](crate::PersistenceType::File)
/// and [`FilePath`](crate::PersistenceType::FilePath). Storing a message
/// adds a small record to the end of the log, and acknowledging it adds
/// another, so a burst of publishes costs one write — and, when the store
/// is [`Durable`](Durability::Durable), one flush to the disk — instead of
/// a file created and deleted for each. Recovery reads the log back from
/// the start, and stops at the first record that isn't intact.
///
/// The log is `store.log`, in a directory per client named as for
/// [`FilePersistence`](crate::FilePersistence). Entries that a
/// `FilePersistence` left in that directory are moved into the log when it
/// is opened, so switching stores loses no message.
///
/// The log is preallocated, so that writes don't have to grow the file. It
/// starts again from the beginning whenever nothing is stored, which is the
/// usual state between bursts; when it fills, the entries still stored are
/// copied into a new file, twice the size if they fill more than half of
/// it. After growing, it shrinks back to its initial size the next time it
/// empties.
///
/// Only one process may use a store: the first `open` locks it, until the
/// store is dropped, and another process's `open` fails with
/// [`Error::Persistence`]. The lock is an advisory lock on `store.lock`,
/// which some network file systems don't support.
///
/// An acknowledged message's removal is not written at once, but with the
/// next message stored, when the store is closed, or once 64 are waiting.
/// If the process dies first, those messages are sent again after a
/// restart, which QoS 1 allows and which a QoS 2 message, by then only a
/// PUBREL, takes no harm from.
pub struct LogPersistence {
    base_dir: PathBuf,
    durability: Durability,
    initial_size: u64,
    max_size: Option<u64>,
    st: Option<Open>,
}

/// The state of an open store.
struct Open {
    dir: PathBuf,
    /// Held for as long as the store is; never read.
    _lock: File,
    /// `None` only while the log is being replaced, or after replacing it
    /// failed.
    file: Option<File>,
    /// The log's size.
    cap: u64,
    /// Where the next record goes.
    end: u64,
    /// The checksum of the last record written.
    chain: u32,
    /// Whether the next record written must be a `START`.
    need_start: bool,
    live: HashMap<String, Entry>,
    /// The size of the records of the live entries.
    live_bytes: u64,
    /// Removed keys whose `REMOVE` records are not yet written.
    pending: Vec<String>,
    /// Set when a flush failed and the log could not be replaced: every
    /// write fails until the store is opened again.
    failed: bool,
    durability: Durability,
    initial_size: u64,
    max_size: Option<u64>,
    /// A buffer for encoding records, kept between batches.
    buf: Vec<u8>,
}

impl LogPersistence {
    /// Creates a log store rooted at `base_dir`. Nothing is created or
    /// opened until [`open`](ClientPersistence::open).
    pub fn new<P: Into<PathBuf>>(base_dir: P) -> Self {
        Self {
            base_dir: base_dir.into(),
            durability: Durability::default(),
            initial_size: DEFAULT_INITIAL_SIZE,
            max_size: None,
            st: None,
        }
    }

    /// Sets how far a write goes before it is reported stored. Defaults to
    /// [`Durability::Buffered`].
    ///
    /// With [`Durability::Durable`], each batch of records is flushed to the
    /// disk before it is reported stored: one flush for all the messages
    /// stored together. Set it through
    /// [`CreateOptionsBuilder::persistence_durability`](crate::CreateOptionsBuilder::persistence_durability)
    /// rather than here, unless you are building the store yourself.
    pub fn with_durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    /// Sets the size the log is created with, and shrinks back to after
    /// growing. Defaults to 256 KiB; at least 4 KiB.
    ///
    /// Larger means fewer copies under a deep backlog of unacknowledged
    /// messages; smaller means less written when a client first uses the
    /// store, which matters most on flash storage.
    pub fn with_initial_size(mut self, bytes: u64) -> Self {
        self.initial_size = bytes.max(MIN_INITIAL_SIZE);
        self
    }

    /// Sets the largest the log may grow to. Unlimited by default.
    ///
    /// A message that would take the log past it is not stored, and the
    /// store reports [`Error::Persistence`].
    pub fn with_max_size(mut self, bytes: u64) -> Self {
        self.max_size = Some(bytes);
        self
    }

    fn open_state(&mut self) -> Result<&mut Open> {
        self.st
            .as_mut()
            .ok_or_else(|| persistence_err("the store is not open"))
    }
}

/// Takes the store's lock, or fails if another process holds it.
fn take_lock(dir: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(LOCK_FILE))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(std::fs::TryLockError::WouldBlock) => Err(persistence_err(format!(
            "the store in {} is in use by another process",
            dir.display()
        ))),
        Err(std::fs::TryLockError::Error(e)) if e.kind() == std::io::ErrorKind::Unsupported => {
            warn!(
                "The file system holding {} can't lock files; nothing will stop \
                 another process from using the same store",
                dir.display()
            );
            Ok(lock)
        }
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

impl Open {
    /// Opens the log in `dir`, creating it if need be, and reads it back.
    fn load(dir: PathBuf, lock: File, p: &LogPersistence) -> Result<Self> {
        let path = dir.join(LOG_FILE);
        // A replacement that a crash interrupted before it was renamed into
        // place; the log it would have replaced is still whole.
        match std::fs::remove_file(dir.join(NEW_FILE)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let len = file.metadata()?.len();

        let mut st = Self {
            dir,
            _lock: lock,
            file: None,
            cap: len,
            end: HEADER_LEN,
            chain: 0,
            need_start: true,
            live: HashMap::new(),
            live_bytes: 0,
            pending: Vec::new(),
            failed: false,
            durability: p.durability,
            initial_size: p.initial_size,
            max_size: p.max_size,
            buf: Vec::new(),
        };

        if check_header(&file, len)? {
            let scan = scan(&file, len)?;
            for r in scan.records {
                match r.kind {
                    PUT => st.insert(
                        r.key,
                        Entry {
                            data_at: r.data_at,
                            data_len: r.data_len,
                        },
                    ),
                    REMOVE => {
                        st.forget(&r.key);
                    }
                    _ => {}
                }
            }
            st.end = scan.end;
            st.chain = scan.chain;
            st.file = Some(file);
        } else {
            // New, or created by a run that died before writing the header.
            file.set_len(0)?;
            zero_fill(&file, 0, p.initial_size)?;
            write_at(&file, 0, &header())?;
            file.sync_all()?;
            sync_dir(&st.dir)?;
            st.cap = p.initial_size;
            st.file = Some(file);
        }
        Ok(st)
    }

    fn file(&self) -> Result<&File> {
        self.file
            .as_ref()
            .ok_or_else(|| persistence_err("the store's log could not be reopened"))
    }

    fn flushes(&self) -> bool {
        match self.durability {
            Durability::Buffered => false,
            Durability::Durable => true,
        }
    }

    fn check_usable(&self) -> Result<()> {
        if self.failed {
            Err(persistence_err(
                "a flush of the store failed, and the log could not be replaced; \
                 it can't be written until the store is opened again",
            ))
        } else {
            Ok(())
        }
    }

    fn insert(&mut self, key: String, e: Entry) {
        self.live_bytes += record_len(key.len(), e.data_len);
        let key_len = key.len();
        if let Some(old) = self.live.insert(key, e) {
            self.live_bytes -= record_len(key_len, old.data_len);
        }
    }

    fn forget(&mut self, key: &str) -> bool {
        match self.live.remove(key) {
            Some(e) => {
                self.live_bytes -= record_len(key.len(), e.data_len);
                true
            }
            None => false,
        }
    }

    /// Starts the log again from the beginning, which is what happens when
    /// nothing in it is live: the `START` that the next write begins with
    /// makes everything after it stale. A log that grew shrinks back to its
    /// initial size.
    fn restart(&mut self) -> Result<()> {
        self.pending.clear();
        if self.cap > self.initial_size {
            return self.rewrite(self.initial_size);
        }
        self.end = HEADER_LEN;
        self.chain = 0;
        self.need_start = true;
        Ok(())
    }

    /// Restarts the log and writes its `START` at once, so that the records
    /// before it are stale on the disk too, not just in memory. Flushed when
    /// `flush` is set.
    fn reset_now(&mut self, flush: bool) -> Result<()> {
        self.restart()?;
        if self.need_start {
            self.buf.clear();
            let mut chain = self.chain;
            push_record(&mut self.buf, &mut chain, START, "", &[&salt()]);
            write_at(self.file()?, self.end, &self.buf)?;
            if flush {
                self.file()?.sync_data()?;
            }
            self.end += self.buf.len() as u64;
            self.chain = chain;
            self.need_start = false;
        }
        Ok(())
    }

    /// Makes room for `needed` more bytes: a new log of the same size, with
    /// only the live entries, if they fill less than half of this one, and
    /// otherwise one twice the size, or more, as `needed` requires.
    fn make_room(&mut self, needed: u64) -> Result<()> {
        let required = HEADER_LEN + START_LEN + self.live_bytes + needed;
        let mut cap = self.cap.max(self.initial_size);
        if self.live_bytes * 2 >= self.cap {
            cap *= 2;
        }
        while cap < required {
            cap *= 2;
        }
        if let Some(max) = self.max_size {
            if required > max {
                return Err(persistence_err(format!(
                    "the store's log would grow past its maximum size of {max} bytes"
                )));
            }
            cap = cap.min(max);
        }
        self.rewrite(cap)
    }

    /// Replaces the log with a new one of `cap` bytes that holds only the
    /// live entries, then renames it into place. Held removes are dropped:
    /// the entries they remove aren't copied.
    ///
    /// The old log is closed before the rename and the new one reopened
    /// after, since Windows can't rename over an open file. If the rename
    /// or the reopen fails, the store can't be written until it is opened
    /// again.
    fn rewrite(&mut self, cap: u64) -> Result<()> {
        let new_path = self.dir.join(NEW_FILE);
        let new = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&new_path)?;

        let mut live = HashMap::with_capacity(self.live.len());
        let mut chain = 0u32;
        let mut at = HEADER_LEN;
        let res = (|| -> Result<()> {
            let old = self.file()?;
            write_at(&new, 0, &header())?;
            let mut buf = Vec::with_capacity(64 * 1024);
            push_record(&mut buf, &mut chain, START, "", &[&salt()]);
            let mut data = Vec::new();
            for (key, e) in &self.live {
                data.resize(e.data_len as usize, 0);
                read_at(old, e.data_at, &mut data)?;
                let data_at = push_record(&mut buf, &mut chain, PUT, key, &[&data]);
                live.insert(
                    key.clone(),
                    Entry {
                        data_at: at + data_at as u64,
                        data_len: e.data_len,
                    },
                );
                if buf.len() >= 64 * 1024 {
                    write_at(&new, at, &buf)?;
                    at += buf.len() as u64;
                    buf.clear();
                    // Offsets in `live` are relative to where `buf` starts.
                }
            }
            write_at(&new, at, &buf)?;
            at += buf.len() as u64;
            zero_fill(&new, at, cap.max(at))?;
            new.sync_all()?;
            Ok(())
        })();
        if let Err(e) = res {
            drop(new);
            let _ = std::fs::remove_file(&new_path);
            return Err(e);
        }
        drop(new);

        self.file = None;
        let reopened = std::fs::rename(&new_path, self.dir.join(LOG_FILE))
            .map_err(Error::from)
            .and_then(|()| sync_dir(&self.dir))
            .and_then(|()| {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(self.dir.join(LOG_FILE))
                    .map_err(Error::from)
            });
        match reopened {
            Ok(f) => self.file = Some(f),
            Err(e) => {
                self.failed = true;
                return Err(e);
            }
        }
        self.cap = cap.max(at);
        self.end = at;
        self.chain = chain;
        self.need_start = false;
        self.live = live;
        self.pending.clear();
        Ok(())
    }

    /// The size of the records a batch of puts will take, with the `START`
    /// and held removes that go before them.
    fn batch_len(&self, puts: &[(&str, Vec<&[u8]>)]) -> u64 {
        let mut n = if self.need_start { START_LEN } else { 0 };
        n += self
            .pending
            .iter()
            .map(|k| record_len(k.len(), 0))
            .sum::<u64>();
        for (key, parts) in puts {
            n += record_len(key.len(), parts.iter().map(|p| p.len() as u64).sum());
        }
        n
    }

    /// Encodes the `START` if one is due, the held removes, and `puts` into
    /// `buf`, chained from the log's last record. Returns the new chain, and
    /// where in `buf` each put's data starts.
    fn encode(&mut self, puts: &[(&str, Vec<&[u8]>)]) -> (u32, Vec<usize>) {
        let mut buf = std::mem::take(&mut self.buf);
        buf.clear();
        let mut chain = self.chain;
        if self.need_start {
            push_record(&mut buf, &mut chain, START, "", &[&salt()]);
        }
        for key in &self.pending {
            push_record(&mut buf, &mut chain, REMOVE, key, &[]);
        }
        let at = puts
            .iter()
            .map(|(key, parts)| push_record(&mut buf, &mut chain, PUT, key, parts))
            .collect();
        self.buf = buf;
        (chain, at)
    }

    /// Writes `buf`, encoded by [`encode`](Self::encode), at the end of the
    /// log, and flushes it when `flush` is set. Nothing is updated: the
    /// caller does that once the write has succeeded.
    fn write_buf(&self, flush: bool) -> std::io::Result<()> {
        let file = self.file.as_ref().ok_or(std::io::ErrorKind::NotFound)?;
        write_at(file, self.end, &self.buf)?;
        if flush {
            file.sync_data()?;
        }
        Ok(())
    }

    /// Records that what [`encode`](Self::encode) produced is in the log.
    fn commit(&mut self, puts: &[(&str, Vec<&[u8]>)], chain: u32, at: Vec<usize>) {
        for ((key, parts), data_at) in puts.iter().zip(at) {
            let data_len = parts.iter().map(|p| p.len() as u64).sum();
            self.insert(
                key.to_string(),
                Entry {
                    data_at: self.end + data_at as u64,
                    data_len,
                },
            );
        }
        self.end += self.buf.len() as u64;
        self.chain = chain;
        self.need_start = false;
        self.pending.clear();
    }

    /// Stores a batch of entries: one write, and with `flush` one flush.
    fn put_batch(&mut self, puts: &[(&str, Vec<&[u8]>)], flush: bool) -> Result<()> {
        self.check_usable()?;
        for (key, parts) in puts {
            let len: u64 = parts.iter().map(|p| p.len() as u64).sum();
            if key.len() > u16::MAX as usize || len > MAX_DATA {
                return Err(persistence_err(format!(
                    "the entry {key:?} is too large for the store"
                )));
            }
        }
        if self.live.is_empty() && self.end > HEADER_LEN {
            self.restart()?;
        }
        let needed = self.batch_len(puts);
        if self.end + needed > self.cap {
            self.make_room(needed)?;
        }

        let (chain, at) = self.encode(puts);
        match self.write_buf(false) {
            Ok(()) => {}
            Err(e) => {
                // What was written of it is followed by a `START` next time,
                // so it can't be mistaken for part of the log.
                self.need_start = true;
                return Err(e.into());
            }
        }
        if flush && let Err(e) = self.file()?.sync_data() {
            return self.recover_flush(puts, e);
        }
        self.commit(puts, chain, at);
        Ok(())
    }

    /// After a failed flush the kernel may have dropped the pages it
    /// couldn't write, so a second flush could succeed without the data
    /// ever reaching the disk. The log is never trusted again: the live
    /// entries, flushed before, are copied into a new one, and the batch is
    /// written there from memory, not read back.
    fn recover_flush(&mut self, puts: &[(&str, Vec<&[u8]>)], err: std::io::Error) -> Result<()> {
        warn!(
            "Flushing the persistence store failed ({err}); moving it to a new file in {}",
            self.dir.display()
        );
        let res = (|| -> Result<()> {
            let needed = self.batch_len(puts);
            let cap = self
                .cap
                .max(HEADER_LEN + START_LEN + self.live_bytes + needed);
            self.rewrite(cap)?;
            let (chain, at) = self.encode(puts);
            self.write_buf(true)?;
            self.commit(puts, chain, at);
            Ok(())
        })();
        if res.is_err() {
            self.failed = true;
        }
        res
    }

    /// Writes the held removes, unflushed: a lost one only means a message
    /// sent twice. When nothing is live, the log is restarted instead,
    /// which removes everything at once.
    fn write_removes(&mut self) -> Result<()> {
        if self.pending.is_empty() || self.failed {
            return Ok(());
        }
        if self.live.is_empty() {
            return self.reset_now(false);
        }
        let needed = self.batch_len(&[]);
        if self.end + needed > self.cap {
            // The new log holds only live entries; the removes are moot.
            return self.make_room(0);
        }
        let (chain, at) = self.encode(&[]);
        if let Err(e) = self.write_buf(false) {
            self.need_start = true;
            return Err(e.into());
        }
        self.commit(&[], chain, at);
        Ok(())
    }

    /// Moves entries that a [`FilePersistence`](crate::FilePersistence) left
    /// in the store's directory into the log, flushed, then deletes them.
    /// A crash part way repeats the import next time, which only writes the
    /// same values again.
    fn import_files(&mut self) -> Result<()> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if is_reserved(&name) || !entry.file_type()?.is_file() {
                continue;
            }
            if name.ends_with(TMP_SUFFIX) {
                std::fs::remove_file(entry.path())?;
                continue;
            }
            found.push((name, entry.path()));
        }
        if found.is_empty() {
            return Ok(());
        }
        found.sort();

        let mut data = Vec::with_capacity(found.len());
        for (name, path) in &found {
            data.push((name.as_str(), std::fs::read(path)?));
        }
        let puts: Vec<(&str, Vec<&[u8]>)> = data
            .iter()
            .map(|(name, d)| (*name, vec![d.as_slice()]))
            .collect();
        self.put_batch(&puts, true)?;
        for (_, path) in &found {
            std::fs::remove_file(path)?;
        }
        sync_dir(&self.dir)?;
        info!(
            "Moved {} entr{} from one file each into the persistence log in {}",
            found.len(),
            if found.len() == 1 { "y" } else { "ies" },
            self.dir.display()
        );
        Ok(())
    }
}

impl ClientPersistence for LogPersistence {
    /// Opens the store, creating its directory and log if need be, and
    /// reads the log back. The first call locks the store; later ones, at
    /// the start of each connection attempt, keep the lock and read the log
    /// again, which also makes it writable again after a failure.
    fn open(&mut self, client_id: &str, server_uri: &str) -> Result<()> {
        let dir = self.base_dir.join(store_dir_name(client_id, server_uri));
        let lock = match self.st.take() {
            Some(mut st) if st.dir == dir => {
                if let Err(e) = st.write_removes() {
                    warn!("Could not write removals to the persistence store: {e}");
                }
                st._lock
            }
            _ => {
                super::create_dirs(&dir, self.durability == Durability::Durable)?;
                take_lock(&dir)?
            }
        };
        let mut st = Open::load(dir, lock, self)?;
        st.import_files()?;
        self.st = Some(st);
        Ok(())
    }

    /// Writes the removes still held. The store stays locked, and is read
    /// again by the next [`open`](Self::open).
    fn close(&mut self) -> Result<()> {
        match self.st.as_mut() {
            Some(st) => st.write_removes(),
            None => Ok(()),
        }
    }

    fn put(&mut self, key: &str, buffers: Vec<&[u8]>) -> Result<()> {
        let st = self.open_state()?;
        let flush = st.flushes();
        st.put_batch(&[(key, buffers)], flush)
    }

    /// Stores the whole batch with one write, and when
    /// [`Durable`](Durability::Durable), one flush.
    fn put_many(&mut self, items: Vec<(String, Vec<Bytes>)>) -> Result<()> {
        let st = self.open_state()?;
        let flush = st.flushes();
        let puts: Vec<(&str, Vec<&[u8]>)> = items
            .iter()
            .map(|(k, parts)| (k.as_str(), parts.iter().map(|b| &b[..]).collect()))
            .collect();
        st.put_batch(&puts, flush)
    }

    fn get(&mut self, key: &str) -> Result<Vec<u8>> {
        let st = self.open_state()?;
        let e = *st
            .live
            .get(key)
            .ok_or_else(|| persistence_err(format!("key not found: {key}")))?;
        let mut data = vec![0u8; e.data_len as usize];
        read_at(st.file()?, e.data_at, &mut data)?;
        Ok(data)
    }

    /// Removing a key that isn't there succeeds. The removal is held in
    /// memory and written later; see [`LogPersistence`].
    fn remove(&mut self, key: &str) -> Result<()> {
        let st = self.open_state()?;
        if st.forget(key) {
            st.pending.push(key.to_string());
            if st.pending.len() >= REMOVES_HELD {
                st.write_removes()?;
            }
        }
        Ok(())
    }

    fn keys(&mut self) -> Result<Vec<String>> {
        Ok(self.open_state()?.live.keys().cloned().collect())
    }

    /// Empties the store, and writes that to the log at once: flushed when
    /// the store is [`Durable`](Durability::Durable), so that entries a clean
    /// start discarded can't come back after a crash.
    fn clear(&mut self) -> Result<()> {
        let st = self.open_state()?;
        st.check_usable()?;
        st.live.clear();
        st.live_bytes = 0;
        st.pending.clear();
        let flush = st.flushes();
        st.reset_now(flush)
    }

    fn contains_key(&mut self, key: &str) -> bool {
        self.st.as_ref().is_some_and(|st| st.live.contains_key(key))
    }
}

impl Drop for LogPersistence {
    fn drop(&mut self) {
        if let Some(st) = self.st.as_mut()
            && let Err(e) = st.write_removes()
        {
            warn!("Could not write removals to the persistence store: {e}");
        }
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FilePersistence;

    thread_local! {
        /// A salt for `START` records in place of a random one, so that a
        /// test can know the exact bytes written.
        pub(super) static FIXED_SALT: std::cell::Cell<Option<[u8; 8]>> =
            const { std::cell::Cell::new(None) };
    }

    const ID: &str = "log-client";
    const URI: &str = "tcp://localhost:1883";

    fn open(base: &Path) -> LogPersistence {
        let mut p = LogPersistence::new(base);
        p.open(ID, URI).unwrap();
        p
    }

    fn open_small(base: &Path) -> LogPersistence {
        let mut p = LogPersistence::new(base).with_initial_size(MIN_INITIAL_SIZE);
        p.open(ID, URI).unwrap();
        p
    }

    fn dir(base: &Path) -> PathBuf {
        base.join(store_dir_name(ID, URI))
    }

    /// Drops the store the way a crash would: without writing the removes
    /// it holds. The lock goes with it, as it would with the process.
    fn crash(mut p: LogPersistence) {
        drop(p.st.take());
    }

    fn sorted_keys(p: &mut LogPersistence) -> Vec<String> {
        let mut keys = p.keys().unwrap();
        keys.sort();
        keys
    }

    fn st(p: &LogPersistence) -> &Open {
        p.st.as_ref().unwrap()
    }

    /// The test vector in `doc/persistence-log-format.md`: what this store
    /// writes must match it byte for byte, so that the document is enough
    /// to read and write a compatible log.
    #[test]
    fn test_format_vector() {
        const VECTOR: &str = "\
            5041484f4c4f47000100000000000000\
            7f8d6be40b000000010000efcdab8967452301\
            938cc10f0a000000020200733168656c6c6f\
            c82688350700000002020072320102\
            f61f960e050000000302007331\
            2c81818e080000000202007333616263";
        let vector: Vec<u8> = (0..VECTOR.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&VECTOR[i..i + 2], 16).unwrap())
            .collect();

        FIXED_SALT.set(Some(0x0123_4567_89ab_cdef_u64.to_le_bytes()));
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open_small(tmp.path());
        p.put("s1", vec![b"hello"]).unwrap();
        p.put("r2", vec![&[1, 2]]).unwrap();
        p.remove("s1").unwrap();
        p.put("s3", vec![b"abc"]).unwrap();
        drop(p);
        FIXED_SALT.set(None);

        let log = std::fs::read(dir(tmp.path()).join(LOG_FILE)).unwrap();
        assert_eq!(log.len() as u64, MIN_INITIAL_SIZE);
        assert_eq!(&log[..vector.len()], &vector[..]);
        assert!(log[vector.len()..].iter().all(|&b| b == 0));
    }

    #[test]
    fn test_round_trip() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"hello", b" world"]).unwrap();
        p.put("r2", vec![b"two"]).unwrap();
        assert_eq!(p.get("s1").unwrap(), b"hello world");
        assert!(p.contains_key("r2"));
        assert!(!p.contains_key("s3"));
        assert!(p.get("s3").is_err());

        // A replaced value, a removed key, and a removal of a missing key.
        p.put("s1", vec![b"again"]).unwrap();
        p.remove("r2").unwrap();
        p.remove("r2").unwrap();
        p.remove("nothing").unwrap();
        assert_eq!(sorted_keys(&mut p), ["s1"]);
        drop(p);

        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s1"]);
        assert_eq!(p.get("s1").unwrap(), b"again");
        assert_eq!(st(&p).cap, DEFAULT_INITIAL_SIZE);
        assert_eq!(
            std::fs::metadata(dir(tmp.path()).join(LOG_FILE))
                .unwrap()
                .len(),
            DEFAULT_INITIAL_SIZE
        );
    }

    #[test]
    fn test_put_many() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put_many(vec![
            (
                "s1".into(),
                vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
            ),
            ("s2".into(), vec![Bytes::from_static(b"c")]),
        ])
        .unwrap();
        crash(p);
        let mut p = open(tmp.path());
        assert_eq!(p.get("s1").unwrap(), b"ab");
        assert_eq!(p.get("s2").unwrap(), b"c");
    }

    /// The same store opened again, as the client does at every connection
    /// attempt, keeps its entries and its lock.
    #[test]
    fn test_reopen_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"one"]).unwrap();
        p.put("s2", vec![b"two"]).unwrap();
        p.remove("s2").unwrap();
        p.close().unwrap();
        p.open(ID, URI).unwrap();
        assert_eq!(sorted_keys(&mut p), ["s1"]);
        p.put("s3", vec![b"three"]).unwrap();
        p.open(ID, URI).unwrap();
        assert_eq!(sorted_keys(&mut p), ["s1", "s3"]);

        let mut other = LogPersistence::new(tmp.path());
        assert!(matches!(other.open(ID, URI), Err(Error::Persistence(_))));
        drop(p);
        other.open(ID, URI).unwrap();
        assert_eq!(sorted_keys(&mut other), ["s1", "s3"]);
    }

    /// Removes are held, and written with the next put; a crash before that
    /// brings the entry back, which is the price of not writing them.
    #[test]
    fn test_held_removes() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"one"]).unwrap();
        p.put("s2", vec![b"two"]).unwrap();
        p.remove("s1").unwrap();
        crash(p);
        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s1", "s2"]);

        p.remove("s1").unwrap();
        p.put("s3", vec![b"three"]).unwrap();
        crash(p);
        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s2", "s3"]);

        // Enough of them are written without a put.
        for n in 0..REMOVES_HELD {
            p.put(&format!("k{n}"), vec![b"x"]).unwrap();
        }
        for n in 0..REMOVES_HELD {
            p.remove(&format!("k{n}")).unwrap();
        }
        crash(p);
        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s2", "s3"]);
    }

    /// When nothing is stored the log starts again from the beginning, and
    /// what it wrote before can't come back, even records written again
    /// byte for byte.
    #[test]
    fn test_restart_when_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"one"]).unwrap();
        p.put("s2", vec![b"two"]).unwrap();
        p.put("s3", vec![b"three"]).unwrap();
        let end = st(&p).end;
        p.remove("s1").unwrap();
        p.remove("s2").unwrap();
        p.remove("s3").unwrap();
        p.put("s1", vec![b"one"]).unwrap();
        assert!(st(&p).end < end);
        crash(p);

        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s1"]);
        assert_eq!(p.get("s1").unwrap(), b"one");
    }

    /// Closing an empty store writes a `START`, so that the entries it
    /// held are gone on the disk too.
    #[test]
    fn test_close_when_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"one"]).unwrap();
        p.remove("s1").unwrap();
        p.close().unwrap();
        crash(p);
        let mut p = open(tmp.path());
        assert!(p.keys().unwrap().is_empty());
    }

    /// A record cut short, or with a byte changed, ends the log: the
    /// records before it are kept, and the next write goes after them.
    #[test]
    fn test_torn_tail() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"one"]).unwrap();
        let end = st(&p).end;
        p.put("s2", vec![b"two"]).unwrap();
        crash(p);

        let f = OpenOptions::new()
            .write(true)
            .open(dir(tmp.path()).join(LOG_FILE))
            .unwrap();
        write_at(&f, end + REC_HDR + 4, b"X").unwrap();
        drop(f);

        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s1"]);
        assert_eq!(st(&p).end, end);
        p.put("s3", vec![b"three"]).unwrap();
        crash(p);
        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s1", "s3"]);
    }

    #[test]
    fn test_clear() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = LogPersistence::new(tmp.path()).with_durability(Durability::Durable);
        p.open(ID, URI).unwrap();
        p.put("s1", vec![b"one"]).unwrap();
        p.put("s2", vec![b"two"]).unwrap();
        p.clear().unwrap();
        assert!(p.keys().unwrap().is_empty());
        crash(p);
        let mut p = open(tmp.path());
        assert!(p.keys().unwrap().is_empty());
    }

    /// A full log whose live entries fill less than half of it is compacted
    /// into a file of the same size; one that is fuller doubles; and when it
    /// empties it shrinks back.
    #[test]
    fn test_grow_compact_shrink() {
        let tmp = tempfile::tempdir().unwrap();
        let path = dir(tmp.path()).join(LOG_FILE);
        let len = || std::fs::metadata(&path).unwrap().len();
        let mut p = open_small(tmp.path());
        let data = [7u8; 100];

        // One entry kept, many replaced: compacted, never grown.
        p.put("keep", vec![b"kept"]).unwrap();
        for n in 0..500 {
            p.put("s1", vec![&data[..], &[n as u8]]).unwrap();
        }
        assert_eq!(len(), MIN_INITIAL_SIZE);
        assert_eq!(p.get("s1").unwrap()[100], (499 % 256) as u8);

        // Many live entries: grown.
        for n in 0..200 {
            p.put(&format!("k{n}"), vec![&data[..]]).unwrap();
        }
        assert!(len() > MIN_INITIAL_SIZE);
        assert_eq!(st(&p).cap, len());
        crash(p);

        let mut p = open_small(tmp.path());
        assert_eq!(p.keys().unwrap().len(), 202);
        assert_eq!(p.get("keep").unwrap(), b"kept");
        for n in 0..200 {
            assert_eq!(p.get(&format!("k{n}")).unwrap(), data);
        }

        for key in p.keys().unwrap() {
            p.remove(&key).unwrap();
        }
        p.put("s9", vec![b"nine"]).unwrap();
        assert_eq!(len(), MIN_INITIAL_SIZE);
        crash(p);
        let mut p = open_small(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["s9"]);
    }

    /// An entry larger than the whole log grows it to fit.
    #[test]
    fn test_large_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open_small(tmp.path());
        let big = vec![3u8; 3 * MIN_INITIAL_SIZE as usize];
        p.put("s1", vec![&big]).unwrap();
        crash(p);
        let mut p = open_small(tmp.path());
        assert_eq!(p.get("s1").unwrap(), big);
    }

    #[test]
    fn test_max_size() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = LogPersistence::new(tmp.path())
            .with_initial_size(MIN_INITIAL_SIZE)
            .with_max_size(2 * MIN_INITIAL_SIZE);
        p.open(ID, URI).unwrap();
        let data = [1u8; 1000];
        let mut stored = 0;
        let err = loop {
            match p.put(&format!("s{stored}"), vec![&data[..]]) {
                Ok(()) => stored += 1,
                Err(e) => break e,
            }
        };
        assert!(matches!(err, Error::Persistence(_)));
        assert!(stored >= 4);
        // What was stored is still there, and room made by a removal is used.
        assert_eq!(p.keys().unwrap().len(), stored);
        p.remove("s0").unwrap();
        p.put("again", vec![&data[..]]).unwrap();
    }

    #[test]
    fn test_newer_version_refused() {
        let tmp = tempfile::tempdir().unwrap();
        crash(open(tmp.path()));
        let f = OpenOptions::new()
            .write(true)
            .open(dir(tmp.path()).join(LOG_FILE))
            .unwrap();
        write_at(&f, 8, &(VERSION + 1).to_le_bytes()).unwrap();
        drop(f);
        let mut p = LogPersistence::new(tmp.path());
        assert!(matches!(p.open(ID, URI), Err(Error::Persistence(_))));
    }

    #[test]
    fn test_not_a_log_refused() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir(tmp.path())).unwrap();
        std::fs::write(dir(tmp.path()).join(LOG_FILE), b"something else entirely").unwrap();
        let mut p = LogPersistence::new(tmp.path());
        assert!(matches!(p.open(ID, URI), Err(Error::Persistence(_))));
    }

    /// A record of a kind a newer version wrote fails the open, rather than
    /// ending the log there and losing what follows.
    #[test]
    fn test_unknown_kind_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = open(tmp.path());
        p.put("s1", vec![b"one"]).unwrap();
        let (end, mut chain) = (st(&p).end, st(&p).chain);
        let mut buf = Vec::new();
        push_record(&mut buf, &mut chain, 42, "q1", &[b"future"]);
        write_at(st(&p).file().unwrap(), end, &buf).unwrap();
        crash(p);
        let mut p = LogPersistence::new(tmp.path());
        assert!(matches!(p.open(ID, URI), Err(Error::Persistence(_))));
    }

    /// A log that a crash left without its header is made again.
    #[test]
    fn test_empty_log_file() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir(tmp.path())).unwrap();
        File::create(dir(tmp.path()).join(LOG_FILE)).unwrap();
        let mut p = open(tmp.path());
        assert!(p.keys().unwrap().is_empty());
        p.put("s1", vec![b"one"]).unwrap();
    }

    /// Entries a `FilePersistence` left are moved into the log.
    #[test]
    fn test_import_file_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let mut f = FilePersistence::new(tmp.path());
        f.open(ID, URI).unwrap();
        f.put("s1", vec![b"one"]).unwrap();
        f.put("r2", vec![b"two"]).unwrap();
        drop(f);
        std::fs::write(dir(tmp.path()).join("s3.tmp"), b"partial").unwrap();

        let mut p = open(tmp.path());
        assert_eq!(sorted_keys(&mut p), ["r2", "s1"]);
        assert_eq!(p.get("s1").unwrap(), b"one");
        let mut names: Vec<_> = std::fs::read_dir(dir(tmp.path()))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, [LOCK_FILE, LOG_FILE]);

        // And a `FilePersistence` on the same directory doesn't take the
        // log's files for entries.
        drop(p);
        let mut f = FilePersistence::new(tmp.path());
        f.open(ID, URI).unwrap();
        assert!(f.keys().unwrap().is_empty());
    }

    #[test]
    fn test_durable_round_trip() {
        let tmp = tempfile::tempdir().unwrap();
        let mut p = LogPersistence::new(tmp.path().join("a/b"))
            .with_durability(Durability::Durable)
            .with_initial_size(MIN_INITIAL_SIZE);
        p.open(ID, URI).unwrap();
        for n in 0..100 {
            p.put(&format!("s{n}"), vec![&[n as u8; 100][..]]).unwrap();
        }
        for n in 0..50 {
            p.remove(&format!("s{n}")).unwrap();
        }
        drop(p);
        let mut p = LogPersistence::new(tmp.path().join("a/b"));
        p.open(ID, URI).unwrap();
        assert_eq!(p.keys().unwrap().len(), 50);
        assert_eq!(p.get("s77").unwrap(), [77u8; 100]);
    }

    #[test]
    fn test_not_open() {
        let mut p = LogPersistence::new("unused");
        assert!(p.put("s1", vec![b"x"]).is_err());
        assert!(p.keys().is_err());
        assert!(!p.contains_key("s1"));
        p.close().unwrap();
    }
}
