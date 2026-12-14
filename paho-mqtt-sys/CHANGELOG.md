# Change Log
#
# Eclipse Paho MQTT Rust -sys library.
#
# paho-mqtt-sys
#

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


## Version 0.11.1  (2026-12-14)

- Support for Paho C v1.3.17
    - [Release Notes C v1.3.17](https://github.com/eclipse-paho/paho.mqtt.c/releases/tag/v1.3.17)
    - Faster shutdowns, and numerous bug fixes.
    - Public API is identical to v1.3.16, so this is a minor update.
    - For MQTT v3.1.1, `maxInflight` now also limits the number of incoming QoS 1 and 2 messages.
- Bumped `CREATE_OPTIONS_STRUCT_VERSION` to 3 so that `persistQoS0` is still honoured by Paho C v1.3.17, which now only reads the fields that exist in the stated version of the create options struct.
- Windows bundled builds now always link to `advapi32`, which is needed by the Paho C SHA1 code in non-SSL builds, and by a statically linked OpenSSL.


## Version 0.11.0  (2026-03-25)

- Support for Paho C v1.3.16
    - Performance updates with lower latency for connect and publish
- Bumpled the bindgen dependency to 0.72
- Setting the target compiler version when generating bindings to support MSRV.


## Version 0.10.2

- Minor updates to _build.rs_ mostly for build diagnostics.

