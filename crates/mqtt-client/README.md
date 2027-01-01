# mqtt-client

An async, `tokio`-based MQTT 3.1.1 / MQTT 5.0 client, built on the wire-protocol
codec in [`stem-mqtt-proto`](../mqtt-proto/README.md) that it shares with
[`mqtt-broker`](../mqtt-broker/README.md). Exposed to
Kotlin, Swift, Python, and other languages via
[UniFFI](https://mozilla.github.io/uniffi-rs/).

## Installation

Published on crates.io as `stem-mqtt-client` (not `mqtt-client` — already
taken by an unrelated project). The import path is unaffected:

```sh
cargo add stem-mqtt-client
```

```rust,no_run
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};
```

See the [root README's Installation section](../../README.md#installation)
for every other supported language (Kotlin, Swift, Python, Go, C#, Java, Dart, Node.js and Haskell).

## Layout

- [`stem-mqtt-proto`](../mqtt-proto) — pure, synchronous, allocation-friendly
  codec for the MQTT wire format, re-exported here as `mqtt_client::protocol`
  (and `mqtt_client::error`). No networking or async dependencies, so it is
  unit-tested byte-for-byte and reused as-is by `mqtt-broker`; its modules:
  - `varint` — MQTT variable byte integer encoding.
  - `packet` — the top-level `Packet` enum, fixed header, and remaining-length
    framing/dispatch.
  - `connect`, `publish`, `subscribe`, `ack` — per-packet-type bodies.
  - `properties` — MQTT 5.0 properties (user properties, content type,
    message expiry, etc.); a no-op on MQTT 3.1.1 connections.
- [`src/client/`](src/client) — split by responsibility: `types.rs` (public
  data types), `inner.rs` (live-connection state + pending-ack/QoS-2
  bookkeeping), `io.rs` (read loop, keep-alive loop, wire encode/write),
  `tls.rs` (TLS transport via `rustls`/`tokio-rustls`, type-erased behind a
  `Transport` trait so the rest of the client doesn't care whether it's
  plain TCP or TLS), `mod.rs` (the public `MqttClient` API:
  connect/publish/subscribe/unsubscribe/disconnect — including opt-in
  auto-reconnect and MQTT 3.1.1 QoS 1/2 redelivery).
- [`src/error.rs`](src/error.rs) — `MqttError` / `MqttResult`.

## Rust usage

```rust,no_run
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut opts = ConnectOptions::new("localhost", 1883, "demo-client", MqttVersion::V5);
    opts.keep_alive_secs = 30;

    let client = MqttClient::new(opts);
    let result = client.connect().await?;
    println!("connected, session_present={}", result.session_present);

    client.subscribe("stem/demo".into(), QoS::AtLeastOnce).await?;
    client
        .publish("stem/demo".into(), b"hello".to_vec(), QoS::AtLeastOnce, false)
        .await?;

    client.disconnect().await?;
    Ok(())
}
```

Register an `MqttMessageListener` (before or after `connect()`) to receive
incoming PUBLISH messages and disconnect notifications without polling:

```rust,no_run
# use mqtt_client::{MqttMessage, MqttMessageListener};
struct Printer;
impl MqttMessageListener for Printer {
    fn on_message(&self, message: MqttMessage) {
        println!("{}: {:?}", message.topic, message.payload);
    }
    fn on_disconnected(&self, reason: String) {
        eprintln!("disconnected: {reason}");
    }
}
```

## Robustness

- **Operation timeouts:** MQTT 3.1.1 QoS 1/2 steps retry up to three times. MQTT 5 does not
  retransmit on a live connection: an uncertain QoS 1/2 outcome retires it. Outbound in-flight
  work is not replayed; a resumed session is refused while its outcome is uncertain. A confirmed
  fresh session permits new work but does not establish whether the old message was delivered.
  Packet IDs remain reserved throughout their exchanges; an uncertain operation retains its ID
  until the connection ends. Exhausting all 65,535 IDs returns a session error without sending.
- **Half-open connections** are detected: no data from the broker for 1.5× the keep-alive interval
  declares the connection dead (reported once via `on_disconnected`).
- **Packet-size limit:** `ConnectOptions::max_packet_size` rejects an oversized packet from its header.
- **Input validation:** wildcard/empty topics and malformed filters are rejected locally with
  `MqttError::Protocol` before touching the wire; MQTT 5 failure reason codes on PUBACK/PUBREC/PUBCOMP
  surface as `MqttError::Session`.
- **No credential leaks:** `Debug` output redacts passwords and private keys.
- **Listener safety:** a panic/exception in your `MqttMessageListener` is contained and can't kill the
  connection's read loop.

## Pull-style delivery and enhanced authentication

- **Pull-style:** for runtimes that can't receive callbacks (Dart, Haskell), `enable_message_queue(capacity)`
  then `next_message(timeout_ms)` returns the next incoming message or `None` on timeout;
  `last_disconnect_reason()` is the polling twin of `on_disconnected`. It can be combined with a listener.
- **Enhanced authentication (MQTT 5):** set a nonempty `ConnectOptions::auth_method` and register
  an `MqttAuthExchangeFactory` with `set_auth_exchange_factory`. The factory must return a fresh,
  independent `MqttAuthExchange` for every attempt, including retries, reconnects and attempts whose
  callbacks may still be running after timeout. The library cannot verify this contract across foreign
  runtimes. You can instead use `set_auth_exchange`, but **never share a stateful exchange instance
  between clients**: their per-client callback slots do not isolate shared transcript state. The
  selected exchange's `initial` runs once before every connection
  attempt, `respond` receives optional challenge data, and `verify` must validate the server-final
  data and method-specific transcript before the client becomes connected. For `initial` and `respond`,
  returning `None` aborts; returning `MqttAuthData { data: None }` sends no Authentication Data property,
  whereas `Some(empty)` sends a present-empty property. Do not set static `auth_data` with an exchange.
  Enhanced-auth auto-reconnect requires this exchange and fails closed otherwise. The implementation
  invokes `initial` per attempt, but cannot ensure the application actually generates fresh nonces or
  verifies its transcript correctly. These are hooks, not an authentication algorithm or security audit.

  For compatibility, the legacy `MqttAuthHandler`/`MqttAuthVerifier` pair remains available for manual
  connections. The verifier is mandatory, including when final data is absent. The legacy handler maps
  absent and empty challenge data to the same empty vector; use the exchange if presence matters.
  Static `auth_data` is single-use per client instance after any CONNECT write attempt; a retry needs
  a new client with fresh options or an exchange from the start. Creating another client with the same
  static bytes still replays them: callers must generate new data. `set_enhanced_auth_callbacks` replaces
  the legacy pair atomically, while separate setters can expose an intermediate pair. Selecting an exchange
  or factory replaces the pair, and selecting a legacy callback replaces either for later handshakes.

  The client checks method consistency and duplicate auth properties. Callback panic, timeout or
  verifier rejection fails closed. Callbacks run on blocking workers without the connection-state
  mutex held. A connection attempt occupies a single-flight slot; a concurrent connect is refused
  rather than queued and cannot undo a deliberate disconnect. Disconnect invalidates an uncommitted
  attempt without waiting for the server, but does not stop an already-running blocking callback.
  If a disconnect future itself is cancelled, teardown may remain incomplete; the old connection
  stays reachable for a later disconnect or best-effort drop cleanup. A callback that outlives its timeout
  continues running and retains the per-client callback slot until it returns. A rejecting
  verifier cannot undo a broker-side session or Will already admitted before the CONNACK.

## Foreign-language bindings

```sh
cargo rustc --release -p stem-mqtt-client --lib --crate-type cdylib
cargo run -p stem-mqtt-client --features uniffi/cli --bin uniffi-bindgen -- \
    generate --library ../../target/release/libmqtt_client.so \
    --language kotlin --out-dir bindings/kotlin
```

Or use the repo-level helper, which builds the right `cdylib` for your
platform first: `nu ../../scripts/generate_bindings.nu kotlin`.

## Examples

```sh
cargo run -p stem-mqtt-client --example pub_sub               # connect, subscribe, publish, receive
cargo run -p stem-mqtt-client --example will_and_retain        # Last-Will-and-Testament + retained messages
cargo run -p stem-mqtt-client --example shared_subscriptions   # $share/<group>/... round-robin work queue
cargo run -p stem-mqtt-client --example auth_client            # pairs with `stem-mqtt-broker --example auth_broker`
cargo run -p stem-mqtt-client --example mqtt_versions          # MQTT 3.1.1 + 5.0 on the same broker
cargo run -p stem-mqtt-client --example topics                 # topic hierarchies, `+`/`#` wildcards
cargo run -p stem-mqtt-client --example long_lived_connection  # persistent connection, keep-alive over ~20s
```

All expect a broker listening on `127.0.0.1:1883` (run
`cargo run -p stem-mqtt-broker --bin mqtt-broker` first, or
`cargo run -p stem-mqtt-broker --example simple_broker`).

## Testing

```sh
cargo test -p stem-mqtt-client
```

Protocol round-trip tests live alongside each codec module in [`stem-mqtt-proto`](../mqtt-proto) (`#[cfg(test)]`), with the robustness test, benchmark and fuzz targets. [`tests/compat_paths.rs`](tests/compat_paths.rs) checks that the paths the codec was exported under before the split still import.
[`tests/redelivery.rs`](tests/redelivery.rs) covers MQTT 3.1.1 QoS 1 redelivery and
keep-alive timing with a scripted TCP peer.
[`tests/mqtt5_publish_timeout.rs`](tests/mqtt5_publish_timeout.rs) covers MQTT 5
publish timeout fencing and the absence of same-connection retries. The broker
integration tests cover ordinary QoS handshakes and connection behavior against
a real broker; they are not a proof of all session-recovery paths.
