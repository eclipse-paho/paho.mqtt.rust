// server_uri.rs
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

//! Parsing of server URIs, apart from the transports a build supports.
//!
//! The syntax of a URI is the same in every build, so it is checked here,
//! where the options' `check()` functions can use it with or without a
//! runtime. Whether the build can connect over the URI's transport is the
//! runtime's question; see `async_client::parse_server_uri`.

use crate::{Error, Result};

/// The transport a server URI names, by its scheme.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transport {
    /// `unix://` or `unix:`, a Unix-domain socket.
    #[cfg(unix)]
    Unix,
    /// `mqtt://`, `tcp://`, or no scheme: plain TCP.
    Tcp,
    /// `mqtts://`, `ssl://`, or `tls://`: TLS over TCP.
    Tls,
    /// `ws://`: a WebSocket over TCP.
    Ws,
    /// `wss://`: a WebSocket over TLS.
    Wss,
}

/// A server URI taken apart, whatever transports the build supports.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ServerUri {
    /// The transport its scheme names.
    pub transport: Transport,
    /// The host, without the brackets of an IPv6 address; empty for a Unix
    /// socket.
    pub host: String,
    /// The port, or the scheme's default; 0 for a Unix socket.
    pub port: u16,
    /// For a WebSocket, the HTTP request target, `"/"` when the URI has no
    /// path or query; for a Unix socket, the socket's path; otherwise `"/"`.
    pub path: String,
}

/// Parses the syntax of an MQTT server URI.
///
/// Recognises:
/// - `unix://` or `unix:` — Unix-domain socket path (Unix only)
/// - `mqtt://`, `tcp://`, or no scheme — plain TCP (default port 1883)
/// - `ws://` — WebSocket over TCP (default port 80, HTTP's)
/// - `mqtts://`, `ssl://`, `tls://` — TLS TCP (default port 8883)
/// - `wss://` — WebSocket over TLS (default port 443, HTTPS's)
///
/// If no explicit port is present the default for the scheme is used. An
/// IPv6 host is written in brackets (`tcp://[::1]:1883`) and held without
/// them.
pub(crate) fn parse(uri: &str) -> Result<ServerUri> {
    #[cfg(unix)]
    if let Some(rest) = uri
        .strip_prefix("unix://")
        .or_else(|| uri.strip_prefix("unix:"))
    {
        return Ok(ServerUri {
            transport: Transport::Unix,
            host: String::new(),
            port: 0,
            path: rest.to_string(),
        });
    }

    // A WebSocket URI is an HTTP one (RFC 6455 §3), so its default port is
    // HTTP's, as it was in v1.x.
    let (transport, default_port, http_target, rest) = if let Some(rest) = uri.strip_prefix("ws://")
    {
        (Transport::Ws, 80, true, rest)
    } else if let Some(rest) = uri.strip_prefix("wss://") {
        (Transport::Wss, 443, true, rest)
    } else if let Some(rest) = uri
        .strip_prefix("mqtts://")
        .or_else(|| uri.strip_prefix("ssl://"))
        .or_else(|| uri.strip_prefix("tls://"))
    {
        (Transport::Tls, 8883, false, rest)
    } else if let Some(rest) = uri
        .strip_prefix("mqtt://")
        .or_else(|| uri.strip_prefix("tcp://"))
    {
        (Transport::Tcp, 1883, false, rest)
    } else {
        (Transport::Tcp, 1883, false, uri)
    };

    let (host, port, path) = parse_host_port_path(rest, default_port, http_target)?;
    Ok(ServerUri {
        transport,
        host,
        port,
        path,
    })
}

/// Checks a server URI: its syntax always, and in a build with a runtime,
/// that the build supports its transport.
///
/// Without a runtime there is no client to connect, so which transports the
/// build supports doesn't matter; the URI may well be for a program built
/// with them.
pub(crate) fn check(uri: &str) -> Result<()> {
    #[cfg(any(feature = "tokio", feature = "smol"))]
    return crate::async_client::parse_server_uri(uri).map(drop);
    #[cfg(not(any(feature = "tokio", feature = "smol")))]
    return parse(uri).map(drop);
}

/// Extracts `(host, port, path)` from the authority+path portion of a URI.
///
/// `rest` is the URI with its scheme prefix stripped (e.g. `"broker:1883/mqtt"`).
/// `default_port` is used when no explicit port appears.
///
/// The authority ends at the first `/`, `?` or `#` (RFC 3986 §3.2). What
/// follows it is the request target of a WebSocket connection (`http_target`):
/// its path and query, `"/"` when there are none. A plain MQTT connection has
/// no request to put one in, so there it must be empty or a bare `/`. A
/// fragment is refused either way, as HTTP never sends one, and so is user
/// information (`user@host`): MQTT credentials go in the CONNECT packet,
/// from the connect options, and nothing reads them from the URI.
///
/// The host may be an IPv6 address in brackets (`[::1]:1883`), and is
/// returned without them; see [`split_host_port`].
fn parse_host_port_path(
    rest: &str,
    default_port: u16,
    http_target: bool,
) -> Result<(String, u16, String)> {
    let bad = |why: &str| Error::InvalidArgument(format!("{why} (server URI: {rest})"));

    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    if authority.contains('@') {
        return Err(bad(
            "credentials in a server URI are not used; set the user name and password \
             in the connect options",
        ));
    }
    if tail.contains('#') {
        return Err(bad("a server URI cannot have a fragment ('#')"));
    }
    let path = match tail {
        "" => "/".to_string(),
        t if t.starts_with('?') => format!("/{t}"),
        t => t.to_string(),
    };
    if !http_target && path != "/" {
        return Err(bad(
            "only a WebSocket server URI can have a path or query; \
             an MQTT connection has nowhere to send one",
        ));
    }

    let (host, port) = split_host_port(authority, default_port)
        .map_err(|e| Error::InvalidArgument(format!("{e} (server URI: {rest})")))?;
    Ok((host, port, path))
}

/// Splits the authority of a URI — `host`, `host:port`, `[v6]` or
/// `[v6]:port` — into its host and port, using `default_port` when it
/// gives none.
///
/// An IPv6 address must be in brackets (RFC 3986 §3.2.2), since its own
/// colons would otherwise be taken for the port's; the host is returned
/// without them, which is the form a socket address or a TLS server name
/// wants. The runtime's `host_port` puts them back to write the two out
/// together.
pub(crate) fn split_host_port(authority: &str, default_port: u16) -> Result<(String, u16)> {
    let bad = |what: &str| Error::InvalidArgument(format!("{what} in address: {authority}"));
    let port = |p: &str| p.parse::<u16>().map_err(|_| bad("invalid port"));

    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or_else(|| bad("unclosed '['"))?;
        let port = match after {
            "" => default_port,
            _ => port(after.strip_prefix(':').ok_or_else(|| bad("invalid port"))?)?,
        };
        (host, port)
    } else {
        match authority.split_once(':') {
            None => (authority, default_port),
            Some((_, rest)) if rest.contains(':') => {
                return Err(bad("an IPv6 address must be in brackets"));
            }
            Some((host, p)) => (host, port(p)?),
        }
    };
    if host.is_empty() {
        return Err(bad("no host"));
    }
    Ok((host.to_string(), port))
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    /// Host names, IPv4 and bracketed IPv6 addresses, with and without a
    /// port; the IPv6 host comes back without its brackets.
    #[test]
    fn test_split_host_port() {
        let ok = |a: &str| split_host_port(a, 1883).unwrap();
        assert_eq!(ok("broker"), ("broker".into(), 1883));
        assert_eq!(ok("broker:8883"), ("broker".into(), 8883));
        assert_eq!(ok("10.0.0.1:1"), ("10.0.0.1".into(), 1));
        assert_eq!(ok("[::1]"), ("::1".into(), 1883));
        assert_eq!(ok("[::1]:8883"), ("::1".into(), 8883));
        assert_eq!(ok("[fe80::1%eth0]:1"), ("fe80::1%eth0".into(), 1));

        for bad in [
            "",
            ":1883",
            "[]",
            "[]:1",
            "broker:",
            "broker:x",
            "broker:65536",
            "[::1",
            "[::1]x",
            "[::1]:",
            "[::1]:x",
            "::1",
            "::1:1883",
            "fe80::1",
        ] {
            assert!(
                matches!(split_host_port(bad, 1883), Err(Error::InvalidArgument(_))),
                "{bad:?}"
            );
        }
    }

    /// The syntax is checked whatever transports the build supports: a
    /// `wss://` URI parses in any build, and a bad one fails in any build.
    #[test]
    fn test_parse_is_independent_of_features() {
        let uri = parse("wss://broker/mqtt?x=1").unwrap();
        assert_eq!(uri.transport, Transport::Wss);
        assert_eq!((uri.host.as_str(), uri.port), ("broker", 443));
        assert_eq!(uri.path, "/mqtt?x=1");

        let uri = parse("ssl://[::1]").unwrap();
        assert_eq!(uri.transport, Transport::Tls);
        assert_eq!((uri.host.as_str(), uri.port), ("::1", 8883));

        assert_eq!(parse("broker").unwrap().transport, Transport::Tcp);

        for bad in [
            "tcp://user@broker",
            "tcp://broker/path",
            "tcp://broker:notaport",
            "ws://broker/#frag",
            "bogus://broker",
        ] {
            assert!(
                matches!(parse(bad), Err(Error::InvalidArgument(_))),
                "{bad}"
            );
        }
    }

    /// Without a runtime, `check` takes a URI for any transport; with one,
    /// it also refuses a transport the build lacks.
    #[test]
    fn test_check() {
        assert!(check("tcp://broker:1883").is_ok());
        assert!(check("tcp://broker:notaport").is_err());

        #[cfg(not(any(feature = "tokio", feature = "smol")))]
        for uri in ["ssl://broker", "ws://broker/mqtt", "wss://broker"] {
            assert!(check(uri).is_ok(), "{uri}");
        }
        #[cfg(all(
            any(feature = "tokio", feature = "smol"),
            not(any(feature = "tls", feature = "openssl", feature = "smol-tls"))
        ))]
        assert!(matches!(check("ssl://broker"), Err(Error::TlsNotSupported)));
    }
}
