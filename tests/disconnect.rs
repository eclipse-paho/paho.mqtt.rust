// tests/disconnect.rs
//
// Tests that each disconnect is reported once, to streams and callbacks.
// With Paho C v1.3.17, a v5 DISCONNECT from the server calls both the
// disconnected and connection lost callbacks. (#195) If the application
// has a disconnected callback, only that should be called, after the
// connection is closed.
//
// These need an MQTT server on localhost:1883 that supports v5, and only run
// with the broker-tests feature:
//
//   cargo test --features broker-tests --test disconnect
//

mod common;

use common::*;
use futures::{executor::block_on, StreamExt};
use futures_timer::Delay;
use paho_mqtt as mqtt;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc,
    },
    thread,
    time::Duration,
};

/////////////////////////////////////////////////////////////////////////////
// Streams

// The reconnect loop from #195. The second `None` from a DISCONNECT made
// this retry `reconnect()` forever, getting `CommandIgnored`.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_stream_reconnect_loop() {
    let id = unique_id("loop");
    let topic = id.clone();

    let mut cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    let mut strm = Box::pin(cli.get_stream(25));
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();
    cli.subscribe(&topic, mqtt::QOS_1).wait().unwrap();

    let (tx, rx) = mpsc::channel();

    thread::spawn({
        let cli = cli.clone();
        let sub_topic = topic.clone();
        move || {
            block_on(async {
                while let Some(msg_opt) = strm.next().await {
                    if let Some(msg) = msg_opt {
                        let _ = tx.send(msg.payload_str().to_string());
                    }
                    else {
                        while let Err(_err) = cli.reconnect().await {
                            Delay::new(Duration::from_millis(100)).await;
                        }
                        // The takeover client started a clean session.
                        let _ = cli.subscribe(&sub_topic, mqtt::QOS_1).await;
                        let _ = tx.send("reconnected".to_string());
                    }
                }
            })
        }
    });

    for i in 0..2 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), "reconnected");

        let payload = format!("msg {}", i);
        publish(&topic, &payload);
        assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), payload);
    }

    cli.disconnect(None).wait().unwrap();
}

// start_consuming() gets one `None` for each DISCONNECT.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_consuming_one_none_per_disconnect() {
    let id = unique_id("consume");

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    let rx = cli.start_consuming();
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert!(rx.recv_timeout(TIMEOUT).unwrap().is_none());
        assert!(rx.recv_timeout(QUIET).is_err(), "Got a second notification");

        assert!(!cli.is_connected());
        cli.reconnect().wait().unwrap();
    }

    cli.disconnect(None).wait().unwrap();
}

// get_stream() gets one `None` for each DISCONNECT.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_stream_one_none_per_disconnect() {
    let id = unique_id("stream");

    let mut cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    let rx = cli.get_stream(None);
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert!(recv_async(&rx, TIMEOUT).unwrap().is_none());
        assert!(
            recv_async(&rx, QUIET).is_none(),
            "Got a second notification"
        );

        assert!(!cli.is_connected());
        cli.reconnect().wait().unwrap();
    }

    cli.disconnect(None).wait().unwrap();
}

fn assert_disconnected(ev: Option<mqtt::Event>) {
    match ev {
        Some(mqtt::Event::Disconnected { reason_code, .. }) => {
            assert_eq!(reason_code, mqtt::ReasonCode::SessionTakenOver)
        }
        Some(mqtt::Event::Connected) => panic!("Expected Disconnected, got Connected"),
        Some(mqtt::Event::ConnectionLost) => panic!("Expected Disconnected, got ConnectionLost"),
        Some(_) => panic!("Expected Disconnected, got another event"),
        None => panic!("Expected Disconnected, got nothing"),
    }
}

// start_consuming_events() gets only `Disconnected` for a DISCONNECT.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_consuming_events_only_disconnected() {
    let id = unique_id("consume-events");

    let mut cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    let rx = cli.start_consuming_events(None);
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();
    assert!(matches!(
        rx.recv_timeout(TIMEOUT),
        Ok(mqtt::Event::Connected)
    ));

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert_disconnected(rx.recv_timeout(TIMEOUT).ok());
        assert!(rx.recv_timeout(QUIET).is_err(), "Got a second notification");

        cli.reconnect().wait().unwrap();
        assert!(matches!(
            rx.recv_timeout(TIMEOUT),
            Ok(mqtt::Event::Connected)
        ));
    }

    cli.disconnect(None).wait().unwrap();
}

// get_event_stream() gets only `Disconnected` for a DISCONNECT.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_event_stream_only_disconnected() {
    let id = unique_id("event-stream");

    let mut cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    let rx = cli.get_event_stream(None);
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();
    assert!(matches!(
        recv_async(&rx, TIMEOUT),
        Some(mqtt::Event::Connected)
    ));

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert_disconnected(recv_async(&rx, TIMEOUT));
        assert!(
            recv_async(&rx, QUIET).is_none(),
            "Got a second notification"
        );

        cli.reconnect().wait().unwrap();
        assert!(matches!(
            recv_async(&rx, TIMEOUT),
            Some(mqtt::Event::Connected)
        ));
    }

    cli.disconnect(None).wait().unwrap();
}

// An event stream still reports a real lost connection, after a DISCONNECT.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_event_stream_connection_lost_after_disconnect() {
    let id = unique_id("event-lost");
    let proxy = Proxy::start();

    let mut cli = new_client(&proxy.uri(), &id, mqtt::MQTT_VERSION_5);
    let rx = cli.get_event_stream(None);
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();
    assert!(matches!(
        recv_async(&rx, TIMEOUT),
        Some(mqtt::Event::Connected)
    ));

    take_over(&id, mqtt::MQTT_VERSION_5);
    assert_disconnected(recv_async(&rx, TIMEOUT));

    cli.reconnect().wait().unwrap();
    assert!(matches!(
        recv_async(&rx, TIMEOUT),
        Some(mqtt::Event::Connected)
    ));

    proxy.drop_connections();
    assert!(matches!(
        recv_async(&rx, TIMEOUT),
        Some(mqtt::Event::ConnectionLost)
    ));
    assert!(
        recv_async(&rx, QUIET).is_none(),
        "Got a second notification"
    );
}

/////////////////////////////////////////////////////////////////////////////
// Callbacks

// Waits for the client to be connected, such as after a reconnect from a
// callback.
fn wait_connected(cli: &mqtt::AsyncClient) -> bool {
    for _ in 0..50 {
        if cli.is_connected() {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    false
}

// A disconnected callback that reports what it saw, and reconnects.
// It can't wait for the token, since it completes on the same thread.
fn reconnecting_disconnected_callback(
    tx: mpsc::Sender<String>,
) -> impl FnMut(&mqtt::AsyncClient, mqtt::Properties, mqtt::ReasonCode) + Send + 'static {
    move |cli, _props, reason| {
        let _ = tx.send(format!(
            "disconnected {:?}, connected: {}",
            reason,
            cli.is_connected()
        ));
        drop(cli.reconnect());
    }
}

const DISCONNECTED: &str = "disconnected SessionTakenOver, connected: false";

// With both callbacks, only the disconnected one is called for a DISCONNECT.
// It's called after the connection is closed, and reconnect() works from it.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_both_callbacks_only_disconnected() {
    let id = unique_id("both-callbacks");

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    let rx = cli.start_consuming();

    let (tx, cb_rx) = mpsc::channel();
    cli.set_disconnected_callback(reconnecting_disconnected_callback(tx.clone()));
    cli.set_connection_lost_callback(move |_cli| {
        let _ = tx.send("connection lost".to_string());
    });

    cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();

    for _ in 0..5 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert_eq!(cb_rx.recv_timeout(TIMEOUT).unwrap(), DISCONNECTED);
        assert!(rx.recv_timeout(TIMEOUT).unwrap().is_none());

        assert!(wait_connected(&cli), "reconnect() from the callback failed");
        assert!(
            cb_rx.recv_timeout(QUIET).is_err(),
            "Got a second notification"
        );
        assert!(rx.recv_timeout(QUIET).is_err(), "Got a second None");
    }

    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// The disconnected callback works without the other callbacks, and after
// consuming stops.
fn disconnected_callback_only(stop_consuming: bool) {
    let id = unique_id(&format!("disconnected-only-{}", stop_consuming));

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);
    if stop_consuming {
        let _rx = cli.start_consuming();
        cli.stop_consuming();
    }

    let (tx, cb_rx) = mpsc::channel();
    cli.set_disconnected_callback(reconnecting_disconnected_callback(tx));

    cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert_eq!(cb_rx.recv_timeout(TIMEOUT).unwrap(), DISCONNECTED);
        assert!(wait_connected(&cli), "reconnect() from the callback failed");
        assert!(
            cb_rx.recv_timeout(QUIET).is_err(),
            "Got a second notification"
        );
    }

    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_disconnected_callback_only() {
    disconnected_callback_only(false);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_disconnected_callback_after_stop_consuming() {
    disconnected_callback_only(true);
}

// With only a connection lost callback, it's called for a DISCONNECT.
// Paho C before v1.3.17 didn't call it, so v0.14.0 never did.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_connection_lost_callback_only() {
    let id = unique_id("lost-only");

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);

    let (tx, cb_rx) = mpsc::channel();
    cli.set_connection_lost_callback(move |cli| {
        let _ = tx.send(cli.is_connected());
    });

    cli.connect(conn_opts(mqtt::MQTT_VERSION_5))
        .wait_for(TIMEOUT)
        .unwrap();

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert!(!cb_rx.recv_timeout(TIMEOUT).unwrap());
        assert!(
            cb_rx.recv_timeout(QUIET).is_err(),
            "Got a second notification"
        );
        cli.reconnect().wait_for(TIMEOUT).unwrap();
    }

    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

// With automatic reconnect, with and without calling reconnect() from the
// disconnected callback.
fn auto_reconnect(reconnect_in_callback: bool) {
    let id = unique_id(&format!("auto-reconnect-{}", reconnect_in_callback));

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_5);

    let (tx, cb_rx) = mpsc::channel();
    cli.set_disconnected_callback(move |cli, _props, reason| {
        let _ = tx.send(format!(
            "disconnected {:?}, connected: {}",
            reason,
            cli.is_connected()
        ));
        if reconnect_in_callback {
            drop(cli.reconnect());
        }
    });

    let opts = mqtt::ConnectOptionsBuilder::new_v5()
        .automatic_reconnect(Duration::from_millis(100), Duration::from_secs(1))
        .connect_timeout(Duration::from_secs(5))
        .finalize();
    cli.connect(opts).wait_for(TIMEOUT).unwrap();

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_5);
        assert_eq!(cb_rx.recv_timeout(TIMEOUT).unwrap(), DISCONNECTED);
        assert!(wait_connected(&cli), "The client didn't reconnect");
        assert!(
            cb_rx.recv_timeout(QUIET).is_err(),
            "Got a second notification"
        );
        assert!(cli.is_connected());
    }

    cli.disconnect(None).wait_for(TIMEOUT).unwrap();
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_auto_reconnect() {
    auto_reconnect(false);
}

#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_auto_reconnect_and_reconnect_in_callback() {
    auto_reconnect(true);
}

// A real lost connection is still reported after a DISCONNECT, including
// when the connection lost callback is set after the DISCONNECT, and when
// the connected callback was removed.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT v5 server on localhost:1883; enable the broker-tests feature"
)]
fn test_connection_lost_after_disconnect() {
    let id = unique_id("lost");
    let proxy = Proxy::start();

    let cli = new_client(&proxy.uri(), &id, mqtt::MQTT_VERSION_5);

    let nones = Arc::new(AtomicUsize::new(0));
    cli.set_message_callback({
        let nones = Arc::clone(&nones);
        move |_cli, msg| {
            if msg.is_none() {
                nones.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    cli.set_disconnected_callback(|_cli, _props, _reason| {});
    cli.set_connected_callback(|_cli| {});
    cli.remove_connected_callback();

    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();

    // No connection lost handler yet, so the C library won't call it.
    take_over(&id, mqtt::MQTT_VERSION_5);
    thread::sleep(QUIET);
    assert_eq!(nones.load(Ordering::SeqCst), 1);

    cli.reconnect().wait().unwrap();

    let (tx, rx) = mpsc::channel();
    cli.set_connection_lost_callback(move |_cli| {
        let _ = tx.send(());
    });

    proxy.drop_connections();
    rx.recv_timeout(TIMEOUT).unwrap();
    thread::sleep(QUIET);
    assert_eq!(nones.load(Ordering::SeqCst), 2);
}

// v3: a lost connection is reported once.
#[test]
#[cfg_attr(
    not(feature = "broker-tests"),
    ignore = "needs an MQTT server on localhost:1883; enable the broker-tests feature"
)]
fn test_v3_one_none_per_disconnect() {
    let id = unique_id("v3");

    let cli = new_client(SERVER, &id, mqtt::MQTT_VERSION_3_1_1);
    let rx = cli.start_consuming();

    let (tx, cb_rx) = mpsc::channel();
    cli.set_connection_lost_callback(move |_cli| {
        let _ = tx.send(());
    });

    cli.connect(conn_opts(mqtt::MQTT_VERSION_3_1_1))
        .wait()
        .unwrap();

    for _ in 0..3 {
        take_over(&id, mqtt::MQTT_VERSION_3_1_1);
        assert!(rx.recv_timeout(TIMEOUT).unwrap().is_none());
        assert!(rx.recv_timeout(QUIET).is_err(), "Got a second notification");
        cb_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(cb_rx.recv_timeout(QUIET).is_err());

        cli.reconnect().wait().unwrap();
    }

    cli.disconnect(None).wait().unwrap();
}
