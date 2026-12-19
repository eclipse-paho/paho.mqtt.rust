// tests/persistence.rs
//
// Tests for user persistence with a store that returns an error when
// asked to remove a missing key. The C library removes every key it might
// have used for an acknowledged message, and used to never complete a
// QoS 1 or 2 publish if any of the removals failed.
//
// These need an MQTT server on localhost:1883 that supports v5, and only run
// with the broker-tests feature:
//
//   cargo test --features broker-tests --test persistence
//

mod common;

use common::*;
use paho_mqtt as mqtt;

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
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_user_persistence_v3() {
    publish_all_qos(mqtt::MQTT_VERSION_3_1_1);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_user_persistence_v5() {
    publish_all_qos(mqtt::MQTT_VERSION_5);
}
