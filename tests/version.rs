// tests/version.rs
//
// Tests for the MQTT version rules, as in the C++ library:
//
// - Connect options without a version use the one from the create options,
//   if it was set.
// - If the client can publish before connecting, a version set in the
//   create options is locked. Connecting with another one fails.
// - Publishing before connect() with no version in the create options
//   fails, since the C library would save the message with the wrong name.
//
// These need an MQTT server on localhost:1883 that supports v5, and only run
// with the broker-tests feature:
//
//   cargo test --features broker-tests --test version
//

mod common;

use common::*;
use paho_mqtt as mqtt;
use std::{thread, time::Duration};

// Creates a client that can publish before connecting, with a store that
// the test can check.
fn new_offline_client(id: &str, version: Option<u32>, store: &MemPersistence) -> mqtt::AsyncClient {
    let mut bld = mqtt::CreateOptionsBuilder::new()
        .server_uri(SERVER)
        .client_id(id)
        .send_while_disconnected(true)
        .allow_disconnected_send_at_anytime(true)
        .user_persistence(store.clone());
    if let Some(ver) = version {
        bld = bld.mqtt_version(ver);
    }
    bld.create_client().unwrap()
}

// A client subscribed to the topic, to see what arrives.
fn subscriber(topic: &str) -> (mqtt::AsyncClient, mqtt::SyncReceiver<Option<mqtt::Message>>) {
    let cli = new_client(SERVER, &format!("{}-sub", topic), mqtt::MQTT_VERSION_5);
    let rx = cli.start_consuming();
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();
    cli.subscribe(topic, mqtt::QOS_1).wait_for(TIMEOUT).unwrap();
    (cli, rx)
}

// Checks that the messages arrive once each, in order.
fn assert_received(rx: &mqtt::SyncReceiver<Option<mqtt::Message>>, expected: &[String]) {
    for payload in expected {
        let msg = rx.recv_timeout(TIMEOUT).unwrap().unwrap();
        assert_eq!(&msg.payload_str(), payload);
    }
    assert!(rx.recv_timeout(QUIET).is_err(), "Got an extra message");
}

fn assert_err(res: mqtt::Result<mqtt::ServerResponse>, expected: mqtt::Error) {
    match res {
        Err(err) if err.to_string() == expected.to_string() => (),
        res => panic!("Expected {:?}, got {:?}", expected, res.map(|_| ())),
    }
}

// Waits a moment for the store to be emptied after the last ack.
fn assert_store_empty(store: &MemPersistence) {
    for _ in 0..10 {
        if store.keys().is_empty() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("Left in the store: {:?}", store.keys());
}

// Publishes before connecting, then connects with options that don't set
// the version. The messages arrive once, in order, and the store ends up
// empty. Before, the C library saved them as v5 and tried to remove the
// v3 keys, so they were sent again on every restart.
fn publish_before_connect(version: u32) {
    let id = unique_id(&format!("offline-v{}", version));
    let (sub, rx) = subscriber(&id);

    let store = MemPersistence::default();
    let cli = new_offline_client(&id, Some(version), &store);

    let payloads: Vec<String> = (0..3).map(|i| format!("msg {}", i)).collect();
    let toks: Vec<_> = payloads
        .iter()
        .map(|p| cli.publish(mqtt::Message::new(&id, p.as_str(), mqtt::QOS_1)))
        .collect();

    cli.connect(None).wait_for(TIMEOUT).unwrap();
    for tok in toks {
        tok.wait_for(TIMEOUT).unwrap();
    }

    assert_received(&rx, &payloads);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
    assert_store_empty(&store);

    sub.disconnect(None).wait_for(TIMEOUT).unwrap();
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_publish_before_connect_any_v3() {
    publish_before_connect(mqtt::MQTT_VERSION_DEFAULT);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_publish_before_connect_v3_1_1() {
    publish_before_connect(mqtt::MQTT_VERSION_3_1_1);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_publish_before_connect_v5() {
    publish_before_connect(mqtt::MQTT_VERSION_5);
}

// Without a version in the create options, publishing before connect()
// fails and returns the message. Publishing right after connect() works.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_publish_before_connect_no_version() {
    let id = unique_id("offline-no-version");
    let store = MemPersistence::default();
    let cli = new_offline_client(&id, None, &store);

    match cli.try_publish(mqtt::Message::new(&id, "too soon", mqtt::QOS_1)) {
        Err(mqtt::Error::Publish(rc, msg)) => {
            assert_eq!(
                mqtt::Error::from(rc).to_string(),
                mqtt::Error::WrongMqttVersion.to_string()
            );
            assert_eq!(msg.payload_str(), "too soon");
        }
        res => panic!("Expected a publish error, got {:?}", res.map(|_| ())),
    }
    assert!(store.keys().is_empty());

    // Before the connection completes
    let conn_tok = cli.connect(conn_opts(mqtt::MQTT_VERSION_3_1_1));
    let tok = cli
        .try_publish(mqtt::Message::new(&id, "after connect", mqtt::QOS_1))
        .unwrap();

    conn_tok.wait_for(TIMEOUT).unwrap();
    tok.wait_for(TIMEOUT).unwrap();
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
    assert_store_empty(&store);
}

// A locked client rejects another version, and keeps its messages. It can
// still connect with its own version, and then sends them.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_locked_version() {
    let id = unique_id("locked");
    let (sub, rx) = subscriber(&id);

    let store = MemPersistence::default();
    let cli = new_offline_client(&id, Some(mqtt::MQTT_VERSION_5), &store);
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);

    let tok = cli.publish(mqtt::Message::new(&id, "queued", mqtt::QOS_1));
    assert!(!store.keys().is_empty());

    for ver in [
        mqtt::MQTT_VERSION_3_1_1,
        mqtt::MQTT_VERSION_3_1,
        mqtt::MQTT_VERSION_DEFAULT,
    ] {
        assert_err(
            cli.connect(conn_opts(ver)).wait_for(TIMEOUT),
            mqtt::Error::WrongMqttVersion,
        );
        assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);
    }

    cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();
    tok.wait_for(TIMEOUT).unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);

    assert_received(&rx, &["queued".to_string()]);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
    assert_store_empty(&store);

    sub.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// A client locked to any v3 can connect with a specific one.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_locked_any_v3() {
    let id = unique_id("locked-any-v3");
    let store = MemPersistence::default();
    let cli = new_offline_client(&id, Some(mqtt::MQTT_VERSION_DEFAULT), &store);

    assert_err(
        cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
            .wait_for(TIMEOUT),
        mqtt::Error::WrongMqttVersion,
    );

    cli.connect(conn_opts(mqtt::MQTT_VERSION_3_1_1))
        .wait_for(TIMEOUT)
        .unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V3_1_1);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// connect(None) uses the version from the create options. Without one,
// it uses v3.x, as before.
fn connect_none(create: Option<u32>, expected: mqtt::MqttVersion) {
    let id = unique_id(&format!("connect-none-{:?}", create));

    let mut bld = mqtt::CreateOptionsBuilder::new()
        .server_uri(SERVER)
        .client_id(&id);
    if let Some(ver) = create {
        bld = bld.mqtt_version(ver);
    }
    let cli = bld.create_client().unwrap();

    let rsp = cli.connect(None).wait_for(TIMEOUT).unwrap();
    let conn_rsp = rsp.connect_response().unwrap();
    assert_eq!(mqtt::MqttVersion::from(conn_rsp.mqtt_version), expected);
    assert_eq!(cli.mqtt_version(), expected);

    cli.disconnect(None).wait_for(TIMEOUT).unwrap();

    // reconnect() uses the same version
    cli.reconnect().wait_for(TIMEOUT).unwrap();
    assert_eq!(cli.mqtt_version(), expected);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_connect_none_v5() {
    connect_none(Some(mqtt::MQTT_VERSION_5), mqtt::MqttVersion::V5);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_connect_none_v3_1_1() {
    connect_none(Some(mqtt::MQTT_VERSION_3_1_1), mqtt::MqttVersion::V3_1_1);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_connect_none_no_version() {
    connect_none(None, mqtt::MqttVersion::V3_1_1);
}

// A v3 persistent session (clean_session(false)) on a client created for
// v5 is still there after reconnecting. Without a session expiry
// interval, a v5 server drops the session on disconnect.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_persistent_session_v5() {
    let id = unique_id("persistent-v5");
    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);

    let opts = mqtt::ConnectOptionsBuilder::new()
        .clean_session(false)
        .finalize();

    for i in 0..2 {
        let rsp = cli.connect(opts.clone()).wait_for(TIMEOUT).unwrap();
        let conn_rsp = rsp.connect_response().unwrap();
        assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);
        assert_eq!(conn_rsp.session_present, i > 0, "connect {}", i);

        if i == 0 {
            cli.subscribe(&id, mqtt::QOS_1).wait_for(TIMEOUT).unwrap();
        }
        cli.disconnect(None).wait_for(TIMEOUT).unwrap();
    }

    // Remove the session from the server.
    let opts = mqtt::ConnectOptionsBuilder::new_v5()
        .clean_start(true)
        .properties(mqtt::properties![mqtt::PropertyCode::SessionExpiryInterval => 0])
        .finalize();
    cli.connect(opts).wait_for(TIMEOUT).unwrap();
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// A client created for v3, which can't publish before connecting, can
// connect with v5, as in the C++ library.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_create_v3_connect_v5() {
    let id = unique_id("create-v3");
    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_3_1_1);

    cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();
    assert_eq!(cli.mqtt_version(), mqtt::MqttVersion::V5);
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}
