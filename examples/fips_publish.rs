// paho-mqtt/examples/fips_publish.rs
//
// Example application for Paho MQTT Rust library.
//
//! This is a simple asynchronous MQTT publisher using a TLS connection
//! made with the FIPS-validated cryptographic module of aws-lc-rs.
//!
//! The sample demonstrates:
//!   - Building the client with the `fips` feature
//!   - Checking that the FIPS module is in FIPS mode
//!   - Connecting to an MQTT server/broker over TLS, verifying its certificate
//!   - Publishing messages asynchronously
//!   - Using async/await
//!
//! It is only built with the `fips` feature, which needs a rustls feature
//! with it (`tls`, or `smol-tls` for the smol backend), and CMake and Go to
//! build the FIPS module:
//!
//!     $ cargo run --features tls,fips --example fips_publish
//!
//! The FIPS module accepts only FIPS-approved algorithms, so the broker's
//! certificate must use them too: an ECDSA P-256 or P-384 key, or an RSA key
//! of at least 2048 bits, signed with SHA-256 or stronger. The test broker in
//! this repository has such a certificate (ECDSA P-256, SHA-256). From the
//! repository root, make its certificates and start it:
//!
//!     $ tests/broker/make_certs.sh
//!     $ mosquitto -c tests/broker/mosquitto.conf
//!
//! The example connects to the broker's TLS listener on port 8883, trusting
//! the test CA (`tests/broker/certs/ca.crt`). Run it from the repository
//! root, or give the host and the CA file on the command line:
//!
//!     $ cargo run --features tls,fips --example fips_publish -- \
//!         mqtts://localhost:8883 /path/to/ca.crt
//!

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

use futures::executor::block_on;
use paho_mqtt as mqtt;
use std::{env, path::PathBuf, process};

/////////////////////////////////////////////////////////////////////////////

fn main() -> mqtt::Result<()> {
    // Initialize the logger from the environment
    env_logger::init();

    // The FIPS module runs its power-on self-tests when it is first used,
    // and is in FIPS mode only if they pass. The client uses the module
    // through rustls, so ask rustls. (An application doing this adds
    // `rustls` to its own dependencies, at the version the client uses.)
    if !rustls::crypto::default_fips_provider().fips() {
        eprintln!("The cryptographic module is not in FIPS mode");
        process::exit(1);
    }
    println!("The cryptographic module is in FIPS mode");

    // Let the user override the host, but note the "mqtts://" protocol.
    let host = env::args()
        .nth(1)
        .unwrap_or_else(|| "mqtts://localhost:8883".to_string());

    // The CA that signed the broker's certificate.
    let trust_store = env::args()
        .nth(2)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("tests/broker/certs/ca.crt"));

    if !trust_store.exists() {
        eprintln!("The trust store file does not exist: {:?}", trust_store);
        eprintln!("  Make it with \"tests/broker/make_certs.sh\", run from the repository root");
        process::exit(1);
    }

    println!("Connecting to host: '{}'", host);

    // Run the client in an async block

    if let Err(err) = block_on(async {
        // Create a client & define connect options
        let cli = mqtt::CreateOptionsBuilder::new()
            .server_uri(&host)
            .client_id("fips_publish_rs")
            .max_buffered_messages(100)
            .create_async_client()?;

        // Nothing here selects the FIPS module: the `fips` feature does,
        // for every TLS connection the client makes. The options only have
        // to stay within what a FIPS deployment allows, so the broker's
        // certificate chain and host name are verified, as they are by
        // default. The cipher suites are the module's FIPS-approved ones;
        // `enabled_cipher_suites` can narrow them, but not add others.
        let tls_opts = mqtt::TlsOptionsBuilder::new()
            .trust_store(trust_store)
            .error_callback(|_, err| {
                eprintln!("TLS error: {}", err);
            })
            .finalize();

        let conn_opts = mqtt::ConnectOptionsBuilder::new()
            .tls_options(tls_opts)
            .finalize();

        cli.connect(conn_opts).await?;
        println!("Connected");

        let msg = mqtt::MessageBuilder::new()
            .topic("test")
            .payload("Hello Rust MQTT FIPS world!")
            .qos(mqtt::QOS_1)
            .finalize();

        cli.publish(msg).await?;
        println!("Published");

        cli.disconnect(None).await?;

        Ok::<(), mqtt::Error>(())
    }) {
        eprintln!("{}", err);
        process::exit(2);
    }
    Ok(())
}
