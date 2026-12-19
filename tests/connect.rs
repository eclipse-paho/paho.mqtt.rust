// tests/connect.rs
//
// Tests for a connect that the C library rejects, for instance because
// another connect is in progress. The client should keep the options and
// version that it had.
//
// These need an MQTT server on localhost:1883 that supports v5, with
// WebSockets on localhost:9001, and only run with the
// broker-tests feature:
//
//   cargo test --features broker-tests --test connect
//

mod common;

use common::*;
use paho_mqtt as mqtt;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

// How long the proxy keeps the first connect in progress.
const DELAY: Duration = Duration::from_millis(500);

fn assert_err(tok: mqtt::ConnectToken, expected: mqtt::Error) {
    match tok.wait_for(TIMEOUT) {
        Err(err) if err.to_string() == expected.to_string() => (),
        res => panic!("Expected {:?}, got {:?}", expected, res.map(|_| ())),
    }
}

fn assert_ignored(tok: mqtt::ConnectToken) {
    assert_err(tok, mqtt::Error::CommandIgnored);
}

// The client keeps the version and options of the connect in progress.
// The C library only accepts a second v3 connect after a v3 one, so the
// second one uses v3.1, to tell them apart.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_connect_while_connecting() {
    let id = unique_id("connecting");
    let proxy = Proxy::start_with(Some(BROKER_ADDR), DELAY);

    let cli = new_client(&proxy.uri(), &id, mqtt::MQTT_VERSION_5);

    let tok = cli.connect(conn_opts(mqtt::MQTT_VERSION_3_1_1));
    assert_ignored(cli.connect(conn_opts(mqtt::MQTT_VERSION_3_1)));
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);

    tok.wait_for(TIMEOUT).unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();

    // reconnect() uses the options from the first connect.
    cli.reconnect().wait_for(TIMEOUT).unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// The same with callbacks. Only the first connect's are called.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_connect_with_callbacks_while_connecting() {
    let id = unique_id("connecting-cb");
    let proxy = Proxy::start_with(Some(BROKER_ADDR), DELAY);

    let cli = new_client(&proxy.uri(), &id, mqtt::MQTT_VERSION_5);

    let first_ok = Arc::new(AtomicUsize::new(0));
    let first_failed = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));

    let tok = cli.connect_with_callbacks(
        conn_opts(mqtt::MQTT_VERSION_3_1_1),
        {
            let n = Arc::clone(&first_ok);
            move |_, _| {
                n.fetch_add(1, Ordering::SeqCst);
            }
        },
        {
            let n = Arc::clone(&first_failed);
            move |_, _, _| {
                n.fetch_add(1, Ordering::SeqCst);
            }
        },
    );

    assert_ignored(cli.connect_with_callbacks(
        conn_opts(mqtt::MQTT_VERSION_3_1),
        {
            let n = Arc::clone(&second);
            move |_, _| {
                n.fetch_add(1, Ordering::SeqCst);
            }
        },
        {
            let n = Arc::clone(&second);
            move |_, _, _| {
                n.fetch_add(1, Ordering::SeqCst);
            }
        },
    ));
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);

    tok.wait_for(TIMEOUT).unwrap();
    thread::sleep(QUIET);
    assert_eq!(first_ok.load(Ordering::SeqCst), 1);
    assert_eq!(first_failed.load(Ordering::SeqCst), 0);
    assert_eq!(second.load(Ordering::SeqCst), 0);
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();

    cli.reconnect().wait_for(TIMEOUT).unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// A client that connected with v3 can't connect with v5. The rejected
// connect doesn't change the version or options.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_connect_wrong_version() {
    let id = unique_id("wrong-version");

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    cli.connect(conn_opts(mqtt::MQTT_VERSION_3_1_1))
        .wait_for(TIMEOUT)
        .unwrap();
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();

    assert_err(
        cli.connect(conn_opts(mqtt::MQTT_VERSION_5)),
        mqtt::Error::WrongMqttVersion,
    );
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);

    cli.reconnect().wait_for(TIMEOUT).unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// The C library keeps the HTTP headers of the connect in progress by pointer,
// and reads them when it moves to the next server. They must not be freed
// by a rejected connect. Run this under valgrind to check for invalid reads.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server with WebSockets on localhost:9001; enable the broker-tests feature"
)]
fn test_ws_connect_while_connecting() {
    let id = unique_id("connecting-ws");

    // The first server closes the connection after a delay, so the
    // C library then tries the second one.
    let failing = Proxy::start_with(None, DELAY);
    let server = Proxy::start_with(Some(WS_BROKER_ADDR), Duration::ZERO);

    let cli = new_client(&failing.ws_uri(), &id, mqtt::MQTT_VERSION_5);

    let opts = mqtt::ConnectOptionsBuilder::new_ws_v5()
        .server_uris(&[failing.ws_uri(), server.ws_uri()])
        .http_headers(&[("X-Test-Header", "first-connect")])
        .connect_timeout(Duration::from_secs(5))
        .finalize();
    let tok = cli.connect(opts);

    let opts = mqtt::ConnectOptionsBuilder::new_ws_v5()
        .http_headers(&[("X-Test-Header", "second-connect")])
        .finalize();
    assert_ignored(cli.connect(opts));

    tok.wait_for(TIMEOUT).unwrap();
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}
