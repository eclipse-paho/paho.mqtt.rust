// paho-mqtt/src/bin/paho_dump_store.rs
//
// Prints what a Paho MQTT client's persistence log holds.
//
// Built only with the `utils` feature:
//
//     cargo run --features utils --bin paho_dump_store -- [--all] [--v3] <store>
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

//! Prints the entries in a client's persistence log (`store.log`), as
//! written by `LogPersistence`.
//!
//! `<store>` is the log file, or the client's store directory holding it.
//! The log is only read, and its lock is not taken, so it can be looked at
//! while a client is using it, though what is printed may then be cut short.
//!
//! By default it prints the live entries, as a client opening the store
//! would see them, with the MQTT packet each holds. With `--all` it prints
//! every record in the order written, and why reading stopped where it did.
//! Packets are decoded as MQTT v5, or v3.1.1 with `--v3`; the log doesn't
//! say which the client used. Publishes stored before they were sent
//! (`q{n}` keys) are always v5, and are shown with the QoS they will be
//! sent at.
//!
//! This reads the file format itself, rather than through the library, so
//! that it can show what the library hides: removed and overwritten
//! records, and a damaged tail. The format is described in the library's
//! `doc/persistence-log-format.md`.

use paho_mqtt::paho_mqtt_codec::{MqttVersion, Packet, RawPacket};
use std::{collections::BTreeMap, path::PathBuf, process::ExitCode};

const MAGIC: &[u8; 8] = b"PAHOLOG\0";
const HEADER_LEN: usize = 16;
const REC_HDR: usize = 8;
const BODY_FIXED: usize = 3;

const START: u8 = 1;
const PUT: u8 = 2;
const REMOVE: u8 = 3;

/// One record read back from the log.
struct Record {
    offset: usize,
    kind: u8,
    key: String,
    data: std::ops::Range<usize>,
}

/// Why reading the log stopped.
enum Stop {
    /// At the end of the file.
    EndOfFile,
    /// At a record length of zero: the preallocated space never written.
    Unwritten,
    /// At a record that doesn't fit in the file, has an impossible length,
    /// or doesn't follow the one before: a torn write, or a record left from
    /// earlier use of the space.
    NotFollowing(&'static str),
    /// At a record of a kind this tool doesn't know.
    UnknownKind(u8),
}

fn scan(log: &[u8]) -> (Vec<Record>, usize, Stop) {
    let mut records = Vec::new();
    let mut at = HEADER_LEN;
    let mut chain = 0u32;
    let stop = loop {
        if at + REC_HDR > log.len() {
            break Stop::EndOfFile;
        }
        let crc = u32::from_le_bytes(log[at..at + 4].try_into().unwrap());
        let len = u32::from_le_bytes(log[at + 4..at + 8].try_into().unwrap()) as usize;
        if len == 0 {
            break Stop::Unwritten;
        }
        if len < BODY_FIXED || at + REC_HDR + len > log.len() {
            break Stop::NotFollowing("its length runs past the end of the file");
        }
        let body = &log[at + REC_HDR..at + REC_HDR + len];
        let mut h = crc32fast::Hasher::new();
        h.update(&chain.to_le_bytes());
        h.update(&log[at + 4..at + 8]);
        h.update(body);
        if h.finalize() != crc {
            break Stop::NotFollowing("its checksum doesn't follow from the record before");
        }
        let kind = body[0];
        let key_len = u16::from_le_bytes([body[1], body[2]]) as usize;
        if BODY_FIXED + key_len > len {
            break Stop::NotFollowing("its key runs past its end");
        }
        let Ok(key) = std::str::from_utf8(&body[BODY_FIXED..BODY_FIXED + key_len]) else {
            break Stop::NotFollowing("its key is not UTF-8");
        };
        if !matches!(kind, START | PUT | REMOVE) {
            break Stop::UnknownKind(kind);
        }
        let data_at = at + REC_HDR + BODY_FIXED + key_len;
        records.push(Record {
            offset: at,
            kind,
            key: key.to_string(),
            data: data_at..at + REC_HDR + len,
        });
        at += REC_HDR + len;
        chain = crc;
    };
    (records, at, stop)
}

/// Describes the entry `key`: the MQTT packet the client stored, and the
/// re-send order it keeps after an outbound one. A publish stored before
/// it was sent (`q{n}`) has a format byte and its QoS ahead of a v5
/// PUBLISH encoded at QoS 0.
fn describe(key: &str, data: &[u8], ver: MqttVersion) -> String {
    let unsent =
        key.len() > 1 && key.starts_with('q') && key[1..].bytes().all(|b| b.is_ascii_digit());
    if unsent {
        return match data {
            [1, qos @ 0..=2, rest @ ..] => {
                format!(
                    "unsent, QoS {qos}: {}",
                    describe_packet(rest, MqttVersion::V5)
                )
            }
            [1, ..] => "unsent, with an invalid QoS".into(),
            [format, ..] => format!("unsent, in unknown format {format}"),
            [] => "unsent, empty".into(),
        };
    }
    describe_packet(data, ver)
}

/// Describes an MQTT packet, and what follows it.
fn describe_packet(data: &[u8], ver: MqttVersion) -> String {
    let mut buf = bytes::BytesMut::from(data);
    let raw = match RawPacket::decode(&mut buf) {
        Ok(Some(raw)) => raw,
        Ok(None) => return "an incomplete packet".into(),
        Err(e) => return format!("not an MQTT packet ({e})"),
    };
    let order = match buf.len() {
        0 => String::new(),
        8 => format!(
            ", order {}",
            u64::from_be_bytes(buf[..].try_into().unwrap())
        ),
        n => format!(", {n} bytes after the packet"),
    };
    let pkt = match Packet::from_raw(raw, ver) {
        Ok(pkt) => pkt,
        Err(e) => return format!("not a valid {ver} packet ({e}){order}"),
    };
    let what = match pkt {
        Packet::Publish(p) => {
            let id = p.packet_id.map(|id| id.to_string()).unwrap_or("-".into());
            format!(
                "PUBLISH id {id}, QoS {}, {}topic {:?}, {} byte payload{}",
                p.qos as u8,
                if p.dup { "DUP, " } else { "" },
                p.topic,
                p.payload.len(),
                if p.retain { ", retained" } else { "" },
            )
        }
        Packet::PubRel(r) => format!("PUBREL id {}", r.packet_id),
        pkt => format!("{:?}", pkt.packet_type()).to_uppercase(),
    };
    what + &order
}

fn kind_name(kind: u8) -> &'static str {
    match kind {
        START => "START",
        PUT => "PUT",
        REMOVE => "REMOVE",
        _ => "?",
    }
}

fn usage() -> ExitCode {
    eprintln!("usage: paho_dump_store [--all] [--v3] <store.log | store directory>");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let mut all = false;
    let mut ver = MqttVersion::V5;
    let mut path = None;
    for arg in std::env::args_os().skip(1) {
        match arg.to_str() {
            Some("--all") => all = true,
            Some("--v3") => ver = MqttVersion::V3_1_1,
            Some("-h" | "--help") => return usage(),
            Some(s) if s.starts_with('-') => return usage(),
            _ if path.is_none() => path = Some(PathBuf::from(arg)),
            _ => return usage(),
        }
    }
    let Some(mut path) = path else {
        return usage();
    };
    if path.is_dir() {
        path.push("store.log");
    }

    let log = match std::fs::read(&path) {
        Ok(log) => log,
        Err(e) => {
            eprintln!("{}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };
    if log.len() < HEADER_LEN || log[..8] != MAGIC[..] {
        eprintln!("{}: not a Paho MQTT persistence log", path.display());
        return ExitCode::FAILURE;
    }
    let version = u16::from_le_bytes([log[8], log[9]]);
    println!(
        "{}: format version {version}, {} bytes",
        path.display(),
        log.len()
    );

    let (records, end, stop) = scan(&log);
    let used = end - HEADER_LEN;
    println!(
        "{} records in {used} bytes ({:.1}% of the file)",
        records.len(),
        100.0 * end as f64 / log.len() as f64
    );

    if all {
        println!();
        for r in &records {
            let data = &log[r.data.clone()];
            let what = match r.kind {
                PUT => format!("{}: {}", r.key, describe(&r.key, data, ver)),
                REMOVE => r.key.clone(),
                _ => format!("salt {}", hex(data)),
            };
            println!("{:>10}  {:<6} {what}", r.offset, kind_name(r.kind));
        }
        println!();
        match stop {
            Stop::EndOfFile => println!("Reading stopped at the end of the file."),
            Stop::Unwritten => {
                println!("Reading stopped at {end}, where nothing has been written.")
            }
            Stop::NotFollowing(why) => println!(
                "Reading stopped at {end}: {why}. It is a record cut short by a crash, or \
                 one left from before the log last started again; either way it is not part \
                 of the log."
            ),
            Stop::UnknownKind(kind) => println!(
                "Reading stopped at {end}: a record of kind {kind}, which this tool doesn't \
                 know. A newer version of the library wrote it, and won't open the log for \
                 an older one."
            ),
        }
    } else if let Stop::UnknownKind(kind) = stop {
        println!(
            "Warning: reading stopped at {end}, at a record of kind {kind} that this tool \
             doesn't know; use a newer version."
        );
    }

    // What a client opening the store would see: the last PUT of each key
    // not removed after it.
    let mut live = BTreeMap::new();
    for r in &records {
        match r.kind {
            PUT => {
                live.insert(r.key.as_str(), r);
            }
            REMOVE => {
                live.remove(r.key.as_str());
            }
            _ => {}
        }
    }
    println!();
    println!("{} live entries", live.len());
    let width = live.keys().map(|k| k.len()).max().unwrap_or(0);
    for (key, r) in live {
        let data = &log[r.data.clone()];
        println!(
            "  {key:<width$}  {:>8} bytes  {}",
            data.len(),
            describe(key, data, ver)
        );
    }
    ExitCode::SUCCESS
}

fn hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}
