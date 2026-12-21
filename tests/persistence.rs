// tests/persistence.rs
//
// Tests for user persistence.
//
// The store returns an error when asked to remove a missing key. The C
// library removes every key it might have used for an acknowledged message,
// and used to never complete a QoS 1 or 2 publish if any of the removals
// failed.
//
// A message in flight when the client stops is restored and sent again by
// the next client with the same store. The C library restores it with the
// version the client was created with, so a client created for v3 must not
// be created as v5, or the message is sent in the v5 format.
//
// These need an MQTT server on localhost:1883 that supports v5, and are only
// built with the broker-tests feature:
//
//   cargo test --features broker-tests --test persistence
//

mod common;

use common::*;
use paho_mqtt as mqtt;
use std::{thread, time::Duration};

fn publish_all_qos(version: u32) {
    let id = unique_id(&format!("persist-v{}", version));
    let store = MemPersistence::default();

    let cli = mqtt::CreateOptionsBuilder::new()
        .server_uri(SERVER)
        .client_id(&id)
        .mqtt_version(version)
        .user_persistence(store.clone())
        .create_client()
        .unwrap();

    cli.connect(conn_opts(version)).wait_for(TIMEOUT).unwrap();

    for qos in 0..=2 {
        for i in 0..3 {
            let msg = mqtt::Message::new(&id, format!("qos {} msg {}", qos, i), qos);
            if let Err(err) = cli.publish(msg).wait_for(TIMEOUT) {
                panic!("QoS {} publish failed: {}", qos, err);
            }
        }
    }

    cli.disconnect(None).wait_for(TIMEOUT).unwrap();

    let keys: Vec<_> = store.map.lock().unwrap().keys().cloned().collect();
    assert!(keys.is_empty(), "Left in the store: {:?}", keys);
}

#[test]
fn test_user_persistence_v3() {
    publish_all_qos(mqtt::MQTT_VERSION_3_1_1);
}

#[test]
fn test_user_persistence_v5() {
    publish_all_qos(mqtt::MQTT_VERSION_5);
}

// The connect options for a persistent v3 session, so the store isn't
// cleared when the client connects.
fn persistent_v3_opts(clean: bool) -> mqtt::ConnectOptions {
    mqtt::ConnectOptionsBuilder::new_v3()
        .clean_session(clean)
        .connect_timeout(TIMEOUT)
        .finalize()
}

#[test]
fn test_inflight_restored_v3() {
    let id = unique_id("inflight-v3");
    let payload = "in flight";
    let store = MemPersistence::default();

    let sub = new_client(SERVER, &format!("{}-sub", id), mqtt::MQTT_VERSION_5);
    let rx = sub.start_consuming();
    sub.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();
    sub.subscribe(&id, mqtt::QOS_1).wait_for(TIMEOUT).unwrap();

    let create = |uri: &str| {
        mqtt::CreateOptionsBuilder::new()
            .server_uri(uri)
            .client_id(&id)
            .mqtt_version(mqtt::MQTT_VERSION_3_1_1)
            .user_persistence(store.clone())
            .create_client()
            .unwrap()
    };

    // The server must have a session for the client, or the C library
    // drops the restored message when the CONNACK says there's none.
    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_3_1_1);
    cli.connect(persistent_v3_opts(false))
        .wait_for(TIMEOUT)
        .unwrap();
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();

    // The first client's server never acknowledges the publish.
    let server = UnackingServer::start();
    let cli = create(&server.uri());
    cli.connect(persistent_v3_opts(false))
        .wait_for(TIMEOUT)
        .unwrap();
    drop(cli.publish(mqtt::Message::new(&id, payload, mqtt::QOS_1)));

    // Wait for it to be sent. It's then saved as "s-1", rather than as
    // the queued command "c-1".
    let sent = || store.keys().iter().any(|k| k.starts_with("s-"));
    let mut waited = Duration::ZERO;
    while !sent() && waited < TIMEOUT {
        thread::sleep(QUIET / 10);
        waited += QUIET / 10;
    }
    assert!(sent(), "The publish wasn't sent: {:?}", store.keys());
    drop(cli);

    // The next client with the same store sends it to the real server.
    let cli = create(SERVER);
    cli.connect(persistent_v3_opts(false))
        .wait_for(TIMEOUT)
        .unwrap();

    let msg = rx.recv_timeout(TIMEOUT).ok().flatten();
    let msg = msg.expect("The restored message wasn't delivered");
    assert_eq!(msg.payload(), payload.as_bytes());

    thread::sleep(QUIET);
    assert!(
        store.keys().is_empty(),
        "Left in the store: {:?}",
        store.keys()
    );

    // Remove the session from the server.
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_3_1_1);
    cli.connect(persistent_v3_opts(true))
        .wait_for(TIMEOUT)
        .unwrap();
    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
    sub.disconnect(None).wait_for(TIMEOUT).unwrap();
}
