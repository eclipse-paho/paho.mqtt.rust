// paho-mqtt/examples/tls_publish.rs
//
// Example application for Paho MQTT Rust library.
//
//! This is a simple asynchronous MQTT publisher using a TLS secured
//! connection via the Paho MQTT Rust Library.
//!
//! The sample demonstrates:
//!   - Connecting to an MQTT server/broker securely
//!   - Setting TLS options
//!   - Publishing messages asynchronously
//!   - Using using async/await
//!
//! We can test this with the test broker in this repository. From the
//! repository root, make its certificates and start it:
//!
//!     $ tests/broker/make_certs.sh
//!     $ mosquitto -c tests/broker/mosquitto.conf
//!
//! The example connects to the broker's mutual-TLS listener on port 8884,
//! trusting the test CA (`tests/broker/certs/ca.crt`) and presenting the
//! client certificate in `tests/broker/certs/client.pem`. Run it from the
//! repository root, or give the host, trust store, and key store on the
//! command line:
//!
//!     $ tls_publish [server_uri [trust_store [key_store]]]
//!
//! The same broker takes secure WebSocket connections on port 9002, with
//! the connection string `wss://localhost:9002` (and the `websocket`
//! feature).
//!

/*******************************************************************************
 * Copyright (c) 2017-2024 Frank Pagliughi <fpagliughi@mindspring.com>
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

use futures::executor::block_on;
use paho_mqtt as mqtt;
use std::{env, path::PathBuf, process};

/////////////////////////////////////////////////////////////////////////////

fn main() -> mqtt::Result<()> {
    // Initialize the logger from the environment
    env_logger::init();

    // Let the user override the host, but note the "mqtts://" protocol.
    let host = env::args()
        .nth(1)
        .unwrap_or_else(|| "mqtts://localhost:8884".to_string());

    // The CA that signed the broker's certificate, and the client's own
    // certificate and private key, from tests/broker/make_certs.sh.
    let trust_store = env::args()
        .nth(2)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("tests/broker/certs/ca.crt"));

    let key_store = env::args()
        .nth(3)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("tests/broker/certs/client.pem"));

    for file in [&trust_store, &key_store] {
        if !file.exists() {
            eprintln!("The file does not exist: {:?}", file);
            eprintln!(
                "  Make it with \"tests/broker/make_certs.sh\", run from the repository root"
            );
            process::exit(1);
        }
    }

    println!("Connecting to host: '{}'", host);

    // Run the client in an async block

    if let Err(err) = block_on(async {
        // Create a client & define connect options
        let cli = mqtt::CreateOptionsBuilder::new()
            .server_uri(&host)
            .client_id("tls_publish_rs")
            .max_buffered_messages(100)
            .create_async_client()?;

        let tls_opts = mqtt::TlsOptionsBuilder::new()
            .trust_store(trust_store)
            .key_store(key_store)
            .error_callback(|_, s| {
                eprintln!("TLS error: {}", s);
            })
            .finalize();

        // The test broker lets in any user name and password, or none.
        let conn_opts = mqtt::ConnectOptionsBuilder::new()
            .tls_options(tls_opts)
            .user_name("testuser")
            .password("testpassword")
            .finalize();

        cli.connect(conn_opts).await?;

        let msg = mqtt::MessageBuilder::new()
            .topic("test")
            .payload("Hello Rust MQTT secure world!")
            .qos(mqtt::QOS_1)
            .finalize();

        cli.publish(msg).await?;
        cli.disconnect(None).await?;

        Ok::<(), mqtt::Error>(())
    }) {
        eprintln!("{}", err);
    }
    Ok(())
}
