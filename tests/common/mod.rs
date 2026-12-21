// tests/common/mod.rs
//
// Helpers for the tests that need an MQTT server.
//

#![allow(dead_code)]

use futures::{executor::block_on, future};
use futures_timer::Delay;
use paho_mqtt as mqtt;
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

pub const SERVER: &str = "tcp://localhost:1883";
pub const BROKER_ADDR: &str = "localhost:1883";
pub const WS_BROKER_ADDR: &str = "localhost:9001";

// How long to wait for something that should happen.
pub const TIMEOUT: Duration = Duration::from_secs(5);

// How long to wait to see that something doesn't happen.
pub const QUIET: Duration = Duration::from_millis(500);

// A unique client ID and topic for each test, since they run in parallel.
pub fn unique_id(name: &str) -> String {
    format!("rust-test-{}-{}", name, std::process::id())
}

pub fn new_client(uri: &str, client_id: &str, version: u32) -> mqtt::AsyncClient {
    mqtt::CreateOptionsBuilder::new()
        .server_uri(uri)
        .client_id(client_id)
        .mqtt_version(version)
        .create_client()
        .unwrap()
}

pub fn conn_opts(version: u32) -> mqtt::ConnectOptions {
    mqtt::ConnectOptionsBuilder::with_mqtt_version(version)
        .connect_timeout(Duration::from_secs(5))
        .finalize()
}

// Connects a second client with the same ID, which takes over the session.
// For v5 the server sends the first client a DISCONNECT with reason code
// SessionTakenOver. For v3 it just closes the connection.
pub fn take_over(client_id: &str, version: u32) {
    let cli = new_client(SERVER, client_id, version);
    cli.connect(conn_opts(version)).wait().unwrap();
    // The first client might already have taken the session back.
    let _ = cli.disconnect(None).wait();
}

pub fn publish(topic: &str, payload: &str) {
    let cli = new_client(SERVER, &format!("{}-pub", topic), mqtt::MQTT_VERSION_5);
    cli.connect(conn_opts(mqtt::MQTT_VERSION_5)).wait().unwrap();
    cli.publish(mqtt::Message::new(topic, payload, mqtt::QOS_1))
        .wait()
        .unwrap();
    cli.disconnect(None).wait().unwrap();
}

// Receives from an async channel, with a timeout.
pub fn recv_async<T>(rx: &mqtt::AsyncReceiver<T>, timeout: Duration) -> Option<T> {
    block_on(async {
        match future::select(Box::pin(rx.recv()), Delay::new(timeout)).await {
            future::Either::Left((Ok(val), _)) => Some(val),
            _ => None,
        }
    })
}

// An in-memory store, like the one in the `async_persist_publish` example.
// The map is shared so the test can check what's left in it. Removing
// a missing key returns an error.
#[derive(Clone, Default)]
pub struct MemPersistence {
    pub map: Arc<Mutex<HashMap<String, Vec<u8>>>>,
}

impl mqtt::ClientPersistence for MemPersistence {
    fn open(&mut self, _client_id: &str, _server_uri: &str) -> mqtt::Result<()> {
        Ok(())
    }

    fn close(&mut self) -> mqtt::Result<()> {
        Ok(())
    }

    fn put(&mut self, key: &str, buffers: Vec<&[u8]>) -> mqtt::Result<()> {
        self.map
            .lock()
            .unwrap()
            .insert(key.to_string(), buffers.concat());
        Ok(())
    }

    fn get(&mut self, key: &str) -> mqtt::Result<Vec<u8>> {
        self.map
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or(mqtt::Error::PersistenceError)
    }

    // Returns an error for a missing key.
    fn remove(&mut self, key: &str) -> mqtt::Result<()> {
        self.map
            .lock()
            .unwrap()
            .remove(key)
            .map(|_| ())
            .ok_or(mqtt::Error::PersistenceError)
    }

    fn keys(&mut self) -> mqtt::Result<Vec<String>> {
        Ok(self.map.lock().unwrap().keys().cloned().collect())
    }

    fn clear(&mut self) -> mqtt::Result<()> {
        self.map.lock().unwrap().clear();
        Ok(())
    }

    fn contains_key(&mut self, key: &str) -> bool {
        self.map.lock().unwrap().contains_key(key)
    }
}

impl MemPersistence {
    // The keys in the store.
    pub fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self.map.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }
}

// A TCP proxy to the server. It can drop its connections, to simulate a
// lost connection without a DISCONNECT packet, and delay new connections,
// to keep a connect in progress.
pub struct Proxy {
    port: u16,
    conns: Arc<Mutex<Vec<TcpStream>>>,
}

impl Proxy {
    // A proxy to the MQTT server.
    pub fn start() -> Self {
        Self::start_with(Some(BROKER_ADDR), Duration::ZERO)
    }

    // A proxy that waits before connecting to the target. If there's no
    // target, it closes the connection after waiting.
    pub fn start_with(target: Option<&'static str>, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let conns = Arc::new(Mutex::new(Vec::new()));

        thread::spawn({
            let conns = Arc::clone(&conns);
            move || {
                for cli in listener.incoming().flatten() {
                    let conns = Arc::clone(&conns);
                    thread::spawn(move || {
                        thread::sleep(delay);
                        let Some(Ok(srv)) = target.map(TcpStream::connect)
                        else {
                            let _ = cli.shutdown(Shutdown::Both);
                            return;
                        };
                        {
                            let mut conns = conns.lock().unwrap();
                            conns.push(cli.try_clone().unwrap());
                            conns.push(srv.try_clone().unwrap());
                        }
                        Self::pipe(cli.try_clone().unwrap(), srv.try_clone().unwrap());
                        Self::pipe(srv, cli);
                    });
                }
            }
        });

        Self { port, conns }
    }

    fn pipe(mut from: TcpStream, mut to: TcpStream) {
        thread::spawn(move || {
            let _ = io::copy(&mut from, &mut to);
            let _ = to.shutdown(Shutdown::Both);
        });
    }

    pub fn uri(&self) -> String {
        format!("tcp://127.0.0.1:{}", self.port)
    }

    pub fn ws_uri(&self) -> String {
        format!("ws://127.0.0.1:{}", self.port)
    }

    pub fn drop_connections(&self) {
        for s in self.conns.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

// A fake MQTT v3 server that accepts each connection, but never
// acknowledges anything, so a QoS 1 or 2 publish stays in flight.
pub struct UnackingServer {
    port: u16,
}

impl UnackingServer {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        thread::spawn(move || {
            for mut cli in listener.incoming().flatten() {
                thread::spawn(move || {
                    // Read the CONNECT, and accept it with a v3 CONNACK.
                    let mut buf = [0u8; 1024];
                    if !matches!(cli.read(&mut buf), Ok(n) if n > 0) {
                        return;
                    }
                    let _ = cli.write_all(&[0x20, 0x02, 0x00, 0x00]);
                    // Then ignore everything.
                    while matches!(cli.read(&mut buf), Ok(n) if n > 0) {}
                });
            }
        });

        Self { port }
    }

    pub fn uri(&self) -> String {
        format!("tcp://127.0.0.1:{}", self.port)
    }
}
