// paho-mqtt/src/runtime/proxy.rs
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
//! HTTP `CONNECT` tunnelling, for reaching a broker through a proxy.
//!
//! A network may let traffic out only through an HTTP proxy. The client
//! opens a TCP connection to the proxy, asks it with `CONNECT` for a tunnel
//! to the broker, and from then on the socket behaves as if it were
//! connected to the broker directly: MQTT, a TLS handshake and a WebSocket
//! upgrade all happen inside the tunnel. `tcp://` and `ws://` use the
//! `http_proxy`, `ssl://` and `wss://` the `https_proxy`, as in v1.x.
//!
//! This module is the protocol half: parsing the proxy URI, building the
//! request, reading the reply. The socket work belongs to whichever backend
//! is in use.

use super::commands::{host_port, split_host_port};
use crate::{Error, ProxyError, Result, connect_options::redact_userinfo};

/// A proxy to tunnel through. Its `Debug` output leaves out the
/// credentials.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Proxy {
    /// Host name or address of the proxy itself.
    pub host: String,
    /// Port of the proxy; 8080 if the URI did not say, as in v1.x (the
    /// Paho C library's `PROXY_DEFAULT_PORT`).
    pub port: u16,
    /// `Proxy-Authorization` header value, when the URI carried credentials.
    pub auth: Option<String>,
}

impl std::fmt::Debug for Proxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Proxy")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("auth", &self.auth.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl Proxy {
    /// Parses a proxy URI.
    ///
    /// Accepts what the environment variables of the same name usually hold:
    /// `http://proxy:3128`, `proxy:3128`, `http://user:pass@proxy:3128`. The
    /// scheme, if any, is ignored — the connection to the proxy is plain TCP
    /// either way, and `https_proxy` names the proxy for a TLS *destination*,
    /// not a TLS proxy.
    ///
    /// The URI in an error has its credentials replaced, as in the `Debug`
    /// output of `ConnectOptions`.
    pub fn parse(uri: &str) -> Result<Self> {
        let shown = || redact_userinfo(uri);
        let rest = uri
            .split_once("://")
            .map_or(uri, |(_scheme, rest)| rest)
            .trim_end_matches('/');

        let (auth, authority) = match rest.rsplit_once('@') {
            Some((creds, authority)) => (Some(basic_auth(creds, &shown())?), authority),
            None => (None, rest),
        };

        if authority.is_empty() {
            return Err(Error::InvalidArgument(format!(
                "proxy URI has no host: {}",
                shown()
            )));
        }
        let (host, port) = split_host_port(authority, 8080)
            .map_err(|e| Error::InvalidArgument(format!("{e} (proxy URI: {})", shown())))?;

        Ok(Self { host, port, auth })
    }

    /// Builds the `CONNECT` request asking this proxy for a tunnel to
    /// `host:port`.
    pub fn connect_request(&self, host: &str, port: u16) -> Vec<u8> {
        let target = host_port(host, port);
        let mut req = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
        if let Some(auth) = &self.auth {
            req.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
        }
        req.push_str("\r\n");
        req.into_bytes()
    }
}

// --------------------------------------------------------------------------

/// Examines the bytes read back from the proxy.
///
/// Returns `Ok(None)` while the response headers are incomplete, so the
/// caller can read more, and `Ok(Some(n))` once the tunnel is open, where
/// `n` is the length of the response — anything after it was sent by the
/// broker and belongs to the caller.
///
/// A status other than 2xx means the proxy refused, and its reason is worth
/// repeating: `407` in particular means the credentials were missing or
/// wrong, which is otherwise a puzzling failure.
pub(crate) fn check_response(buf: &[u8]) -> core::result::Result<Option<usize>, ProxyError> {
    let Some(end) = find_header_end(buf) else {
        // A proxy that says nothing at all is more likely broken than slow.
        if buf.len() > 8192 {
            return Err(ProxyError::OverlongResponse);
        }
        return Ok(None);
    };

    let head = core::str::from_utf8(&buf[..end]).map_err(|_| ProxyError::NotUtf8)?;
    let status_line = head.lines().next().unwrap_or_default();

    // "HTTP/1.1 200 Connection established"
    let mut parts = status_line.split_whitespace();
    let _version = parts.next();
    let code = parts
        .next()
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| ProxyError::MalformedStatusLine(status_line.trim().to_string()))?;

    if (200..300).contains(&code) {
        Ok(Some(end))
    } else {
        Err(ProxyError::Refused {
            status: code,
            status_line: status_line.trim().to_string(),
        })
    }
}

/// Offset just past the blank line that ends the response headers.
fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
}

/// The `Proxy-Authorization` value for the user information of a proxy
/// URI, `user:password`.
///
/// A URI percent-encodes what its user information cannot hold as is — an
/// `@` or `:` in a password, say (RFC 3986 §3.2.1) — so the user and the
/// password are each decoded before going into the header (RFC 7617 §2).
/// They used to go in still encoded, and a proxy would refuse them.
///
/// `shown` is the URI as an error may quote it, without the credentials.
fn basic_auth(creds: &str, shown: &str) -> Result<String> {
    let bad =
        || Error::InvalidArgument(format!("malformed %-escape in proxy credentials: {shown}"));
    let (user, pass) = match creds.split_once(':') {
        Some((u, p)) => (u, Some(p)),
        None => (creds, None),
    };
    let mut plain = percent_decode(user).ok_or_else(bad)?;
    if let Some(p) = pass {
        plain.push(b':');
        plain.extend(percent_decode(p).ok_or_else(bad)?);
    }
    Ok(format!("Basic {}", base64(&plain)))
}

/// Decodes `%XX` escapes, or `None` if one is malformed.
fn percent_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Some(out)
}

/// Minimal base64, for the one header that needs it.
fn base64(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);

    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = u32::from_be_bytes([0, b[0], b[1], b[2]]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[((n >> (18 - 6 * i)) & 0x3F) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_base64() {
        // The padding cases, which are where a hand-rolled encoder goes wrong.
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"foob"), "Zm9vYg==");
        assert_eq!(base64(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64(b"user:pass"), "dXNlcjpwYXNz");
    }

    #[test]
    fn test_parse_proxy_uri() {
        let p = Proxy::parse("http://proxy.example:8080").unwrap();
        assert_eq!(p.host, "proxy.example");
        assert_eq!(p.port, 8080);
        assert_eq!(p.auth, None);

        // No scheme, and the default port.
        let p = Proxy::parse("proxy.example").unwrap();
        assert_eq!(p.host, "proxy.example");
        assert_eq!(p.port, 8080);

        // Credentials become a Basic header.
        let p = Proxy::parse("http://user:pass@proxy.example:3128").unwrap();
        assert_eq!(p.host, "proxy.example");
        assert_eq!(p.auth.as_deref(), Some("Basic dXNlcjpwYXNz"));

        // Percent-escapes in them are decoded first: `u@corp:p:ss`, where
        // the URI could not hold that `@` or the second `:` as is.
        let p = Proxy::parse("http://u%40corp:p%3Ass@proxy").unwrap();
        assert_eq!(
            p.auth.as_deref(),
            Some(&*format!("Basic {}", base64(b"u@corp:p:ss")))
        );
        assert_eq!(p.host, "proxy");
        // A user alone, and non-ASCII.
        let p = Proxy::parse("caf%C3%A9@proxy").unwrap();
        assert_eq!(
            p.auth.as_deref(),
            Some(&*format!("Basic {}", base64("café".as_bytes())))
        );
        for bad in ["u:p%4@proxy", "u:p%zz@proxy", "u%@proxy", "u:%e9%@proxy"] {
            assert!(
                matches!(Proxy::parse(bad), Err(Error::InvalidArgument(m)) if m.contains("%-escape")),
                "{bad}"
            );
        }

        // An IPv6 proxy, held without its brackets.
        let p = Proxy::parse("http://user:pass@[::1]:8080").unwrap();
        assert_eq!((p.host.as_str(), p.port), ("::1", 8080));
        let p = Proxy::parse("[2001:db8::1]").unwrap();
        assert_eq!((p.host.as_str(), p.port), ("2001:db8::1", 8080));

        assert!(matches!(
            Proxy::parse("http://proxy:notaport"),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            Proxy::parse("http://::1:3128"),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            Proxy::parse("http://"),
            Err(Error::InvalidArgument(_))
        ));
    }

    /// An error quotes the URI with its credentials replaced, even a
    /// password holding a `/`.
    #[test]
    fn test_errors_hide_credentials() {
        for (uri, what) in [
            ("http://proxy-user:s3cret@", "no host"),
            ("http://proxy-user:s3cret@proxy:notaport", "invalid port"),
            ("http://proxy-user:s3/cret@proxy:notaport", "invalid port"),
            ("http://proxy-user:s3cret%zz@proxy", "%-escape"),
            ("proxy-user:s3/cret%zz@proxy", "%-escape"),
        ] {
            let Err(Error::InvalidArgument(msg)) = Proxy::parse(uri) else {
                panic!("{uri} parsed");
            };
            assert!(msg.contains(what), "{uri}: {msg}");
            assert!(msg.contains("<redacted>@"), "{uri}: {msg}");
            for secret in ["proxy-user", "s3"] {
                assert!(!msg.contains(secret), "{uri}: {msg}");
            }
        }
    }

    /// `Debug` shows that there are credentials, not what they are.
    #[test]
    fn test_debug_hides_credentials() {
        let p = Proxy::parse("http://user:pass@proxy.example:3128").unwrap();
        let dbg = format!("{p:?}");
        assert!(!dbg.contains(p.auth.as_deref().unwrap()), "{dbg}");
        assert!(dbg.contains("auth: Some(\"<redacted>\")"), "{dbg}");
        assert!(dbg.contains("proxy.example"), "{dbg}");
    }

    #[test]
    fn test_connect_request() {
        let p = Proxy::parse("proxy:3128").unwrap();
        let req = String::from_utf8(p.connect_request("broker.example", 8883)).unwrap();
        assert_eq!(
            req,
            "CONNECT broker.example:8883 HTTP/1.1\r\nHost: broker.example:8883\r\n\r\n"
        );

        // An IPv6 destination goes in brackets, in the request line and Host.
        let req = String::from_utf8(p.connect_request("::1", 8883)).unwrap();
        assert_eq!(
            req,
            "CONNECT [::1]:8883 HTTP/1.1\r\nHost: [::1]:8883\r\n\r\n"
        );

        let p = Proxy::parse("user:pass@proxy").unwrap();
        let req = String::from_utf8(p.connect_request("b", 1883)).unwrap();
        assert!(req.contains("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n"));
        assert!(req.ends_with("\r\n\r\n"));
    }

    #[test]
    fn test_check_response() {
        // Incomplete headers: keep reading.
        assert_eq!(check_response(b"HTTP/1.1 200 OK\r\n").unwrap(), None);

        // Complete and successful; the offset excludes anything that follows.
        let resp = b"HTTP/1.1 200 Connection established\r\n\r\nMQTT-BYTES";
        let n = check_response(resp).unwrap().unwrap();
        assert_eq!(&resp[n..], b"MQTT-BYTES");

        // Any 2xx is a tunnel.
        assert!(
            check_response(b"HTTP/1.0 201 Created\r\n\r\n")
                .unwrap()
                .is_some()
        );

        // A refusal carries the status code and the proxy's own words.
        assert_eq!(
            check_response(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"),
            Err(ProxyError::Refused {
                status: 407,
                status_line: "HTTP/1.1 407 Proxy Authentication Required".into(),
            })
        );

        // Responses that are not well-formed HTTP.
        assert_eq!(
            check_response(b"garbage\r\n\r\n"),
            Err(ProxyError::MalformedStatusLine("garbage".into()))
        );
        assert_eq!(
            check_response(b"HTTP/1.1 200 \xFF\r\n\r\n"),
            Err(ProxyError::NotUtf8)
        );
        assert_eq!(
            check_response(&[b'x'; 8193]),
            Err(ProxyError::OverlongResponse)
        );
    }
}
