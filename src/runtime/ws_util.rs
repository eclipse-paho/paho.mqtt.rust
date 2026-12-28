// paho-mqtt/src/runtime/ws_util.rs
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
//! WebSocket handshake helpers shared by the tokio and smol transports.
//!
//! `tokio-tungstenite` and `async-tungstenite` both re-export the same
//! `tungstenite` crate, so the request builder is written once against that
//! re-export and each transport hands the result to its own `client_async`.

#[cfg(all(feature = "smol-websocket", not(feature = "websocket")))]
use async_tungstenite::tungstenite;
#[cfg(feature = "websocket")]
use tokio_tungstenite::tungstenite;

use crate::{Error, Result};

/// An error for a failed WebSocket upgrade.
///
/// The upgrade is the first exchange over a `wss://` connection's TLS, so a
/// TLS 1.3 server's refusal of the client's certificate, which comes after
/// the handshake, is read here. That one is an [`Error::Tls`], as it would
/// be over `ssl://`; anything else is an [`Error::WebSocket`].
pub(crate) fn ws_upgrade_err(err: tungstenite::Error) -> Error {
    #[cfg(any(feature = "tls", feature = "smol-tls", feature = "openssl"))]
    if let tungstenite::Error::Io(io) = &err
        && let Some(tls) = super::tls_config::tls_cause(io)
    {
        return tls;
    }
    Error::WebSocket(err.to_string())
}

/// The smallest limit on one received frame: tungstenite's default.
const MIN_FRAME_SIZE: usize = 16 << 20;

/// The smallest limit on one received message, which may be sent in several
/// frames: tungstenite's default.
const MIN_MESSAGE_SIZE: usize = 64 << 20;

/// Room in the limits above the largest packet, as a frame may hold several
/// packets (MQTT §6).
const ROOM: usize = 1 << 20;

/// The WebSocket configuration for a connection on which the client accepts
/// packets of up to `max_packet_size` bytes
/// ([`ConnectParams::max_packet_size`](super::commands::ConnectParams::max_packet_size)).
///
/// MQTT allows packets of up to 256 MB, which the server needn't keep to
/// tungstenite's own limits of 16 MiB a frame and 64 MiB a message: over
/// those, the connection would drop, and a QoS 1 or 2 message would be sent
/// again, and refused again, on every reconnect. So the limits follow the
/// largest packet the client accepts, with room for packets sharing a
/// frame, and are never below tungstenite's. The codec still holds each
/// packet to the maximum once its frame has arrived.
///
/// tungstenite reserves room for a whole frame once it has read the frame's
/// header, before its payload arrives, so a server can make the client
/// reserve up to the frame limit: about 257 MB by default. A Maximum Packet
/// Size in the connect properties lowers that, to 16 MiB at the least.
///
/// tungstenite's own default reads in 128 KiB, kept for each connection.
/// Reading in [`READ_CHUNK`](super::backend::READ_CHUNK), as the other
/// transports do, keeps 112 KiB less per connection, and measured as fast:
/// tungstenite hands over each frame's payload without copying it, so the
/// read size matters little once frames are larger than it.
pub(crate) fn ws_config(max_packet_size: u32) -> tungstenite::protocol::WebSocketConfig {
    let limit = usize::try_from(max_packet_size)
        .unwrap_or(usize::MAX)
        .saturating_add(ROOM);
    tungstenite::protocol::WebSocketConfig::default()
        .read_buffer_size(super::backend::READ_CHUNK)
        .max_frame_size(Some(limit.max(MIN_FRAME_SIZE)))
        .max_message_size(Some(limit.max(MIN_MESSAGE_SIZE)))
}

/// Builds an HTTP upgrade request for a WebSocket MQTT connection.
///
/// Uses tungstenite's [`IntoClientRequest`] to derive the request from the
/// URL — which generates a valid `Sec-WebSocket-Key` automatically — then
/// appends the mandatory `Sec-WebSocket-Protocol: mqtt` header and any
/// application-supplied headers from `http_headers`.
///
/// [`IntoClientRequest`]: tungstenite::client::IntoClientRequest
pub(crate) fn build_ws_request(
    url: &str,
    http_headers: &std::collections::HashMap<String, String>,
) -> Result<tungstenite::handshake::client::Request> {
    use tungstenite::{
        client::IntoClientRequest,
        http::header::{HeaderName, HeaderValue},
    };

    let mut request = url
        .into_client_request()
        .map_err(|e| Error::WebSocket(e.to_string()))?;

    {
        let headers = request.headers_mut();
        headers.insert(
            HeaderName::from_static("sec-websocket-protocol"),
            HeaderValue::from_static("mqtt"),
        );
        for (name, value) in http_headers {
            let (h_name, h_val) = parse_header(name, value)?;
            headers.insert(h_name, h_val);
        }
    }

    Ok(request)
}

/// Checks that every application-supplied header is valid HTTP, so that
/// `connect()` can refuse one that is not rather than each connection
/// attempt failing on it.
pub(crate) fn check_headers(
    http_headers: &std::collections::HashMap<String, String>,
) -> Result<()> {
    for (name, value) in http_headers {
        parse_header(name, value)?;
    }
    Ok(())
}

/// One header as `tungstenite` takes it. A name or value that HTTP does not
/// allow (RFC 9110 §5) is an error naming the header — not quoting its
/// value, which may be a credential. It used to be dropped without a word.
fn parse_header(
    name: &str,
    value: &str,
) -> Result<(
    tungstenite::http::header::HeaderName,
    tungstenite::http::header::HeaderValue,
)> {
    use tungstenite::http::header::{HeaderName, HeaderValue};
    let h_name = name
        .parse::<HeaderName>()
        .map_err(|_| Error::InvalidArgument(format!("invalid HTTP header name: {name:?}")))?;
    let h_val = value
        .parse::<HeaderValue>()
        .map_err(|_| Error::InvalidArgument(format!("invalid value for HTTP header {name:?}")))?;
    Ok((h_name, h_val))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A failed upgrade is a WebSocket error, unless the TLS under it was
    /// refused, which is a TLS error as it would be over `ssl://`.
    #[test]
    fn test_ws_upgrade_err() {
        let err = ws_upgrade_err(tungstenite::Error::ConnectionClosed);
        assert!(matches!(err, Error::WebSocket(_)), "{err:?}");
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        let err = ws_upgrade_err(tungstenite::Error::Io(reset));
        assert!(matches!(err, Error::WebSocket(_)), "{err:?}");

        #[cfg(any(feature = "tls", feature = "smol-tls"))]
        {
            let alert = rustls::Error::AlertReceived(rustls::AlertDescription::CertificateRequired);
            let io = std::io::Error::new(std::io::ErrorKind::InvalidData, alert);
            let err = ws_upgrade_err(tungstenite::Error::Io(io));
            assert!(
                matches!(&err, Error::Tls(e) if e.kind() == crate::TlsErrorKind::HandshakeFailed),
                "{err:?}"
            );
        }
    }

    /// Application headers go into the request; one that HTTP does not
    /// allow is an error, from `check_headers` as from the request builder,
    /// naming the header but not quoting its value. It used to be dropped.
    #[test]
    fn test_headers_are_checked() {
        let headers = |pairs: &[(&str, &str)]| -> std::collections::HashMap<String, String> {
            pairs
                .iter()
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .collect()
        };
        let good = headers(&[("X-Client", "paho"), ("Authorization", "Bearer abc")]);
        assert!(check_headers(&good).is_ok());
        let req = build_ws_request("ws://broker/mqtt", &good).unwrap();
        assert_eq!(req.headers()["x-client"], "paho");

        for (bad, what) in [
            (headers(&[("Bad Name", "x")]), "name"),
            (headers(&[("", "x")]), "name"),
            (headers(&[("X-Secret", "line\r\nbreak")]), "value"),
        ] {
            for res in [
                check_headers(&bad).err(),
                build_ws_request("ws://broker/mqtt", &bad).err(),
            ] {
                let Some(Error::InvalidArgument(msg)) = res else {
                    panic!("{bad:?}: {res:?}")
                };
                assert!(msg.contains(what), "{msg}");
                assert!(!msg.contains("break"), "the value is not quoted: {msg}");
            }
        }
    }

    /// The upgrade request for an IPv6 broker names it in brackets, in the
    /// URI and the `Host` header.
    #[test]
    fn test_ws_request_for_ipv6() {
        let url = format!(
            "ws://{}/mqtt",
            crate::runtime::commands::host_port("::1", 9001)
        );
        let req = build_ws_request(&url, &Default::default()).unwrap();
        assert_eq!(req.uri().host(), Some("[::1]"));
        assert_eq!(req.uri().port_u16(), Some(9001));
        assert_eq!(req.headers()["host"], "[::1]:9001");
    }

    // The limits follow the largest packet accepted, with room to spare,
    // but are never below tungstenite's own.
    #[test]
    fn test_ws_config_limits() {
        let cfg = ws_config(paho_mqtt_codec::MAX_PACKET_SIZE);
        let most = paho_mqtt_codec::MAX_PACKET_SIZE as usize + ROOM;
        assert_eq!(cfg.max_frame_size, Some(most));
        assert_eq!(cfg.max_message_size, Some(most));

        let cfg = ws_config(1024);
        assert_eq!(cfg.max_frame_size, Some(MIN_FRAME_SIZE));
        assert_eq!(cfg.max_message_size, Some(MIN_MESSAGE_SIZE));

        let cfg = ws_config(32 << 20);
        assert_eq!(cfg.max_frame_size, Some((32 << 20) + ROOM));
        assert_eq!(cfg.max_message_size, Some(MIN_MESSAGE_SIZE));
    }
}
