# mqtt-broker

An MQTT 3.1.1 / MQTT 5.0 broker, implemented in Rust and exposed to
Kotlin, Swift, Python, and other languages via
[UniFFI](https://mozilla.github.io/uniffi-rs/). Built on the wire-protocol
codec in [`stem-mqtt-proto`](../mqtt-proto/README.md), shared with
[`mqtt-client`](../mqtt-client/README.md), instead of duplicating it.

## Installation

Published on crates.io as `stem-mqtt-broker` (not `mqtt-broker` — kept
consistent with `stem-mqtt-client`'s naming, see that crate's README for
why). The import path is unaffected:

```sh
cargo add stem-mqtt-broker
```

```rust,no_run
use mqtt_broker::{MqttBroker, MqttBrokerConfig};
```

Both client and broker bindings ship for Kotlin, Android, Swift, and Python.
Every other supported language ships both too — one UniFFI-generated package each. See the
[root README's Installation section](../../README.md#installation) for every
supported language.

## Layout

- [`src/broker.rs`](src/broker.rs) — `BrokerState`: composes the three
  subsystems below (only the operations that genuinely span more than one
  of them live here — will delivery on disconnect, retained-message replay
  on subscribe) — and `MqttBroker`, the thin UniFFI-exported handle:
  bind sockets, spawn per-connection tasks, `start()`/`stop()` lifecycle.
- [`src/registry.rs`](src/registry.rs) — `SessionRegistry`: owns the
  `client_id -> Session` map, per-client send/queue/QoS-2 bookkeeping, and
  fan-out (matching a published message to subscribers).
- [`src/retain.rs`](src/retain.rs) — `RetainStore`: the retained-message
  store, and only that.
- [`src/events.rs`](src/events.rs) — `EventHub`: connect/disconnect/publish
  notifications to the foreign-side listener.
- [`src/connection.rs`](src/connection.rs) — per-connection actor: reads and
  decodes packets off the socket, drives the CONNECT handshake, and dispatches
  PUBLISH/SUBSCRIBE/UNSUBSCRIBE/ack packets for one client. Calls straight
  into whichever subsystem above owns a given operation.
- [`src/session.rs`](src/session.rs) — per-client session state: subscriptions,
  in-flight QoS 1/2 packet ids, and (for non-clean sessions) the queued
  message backlog.
- [`src/topic.rs`](src/topic.rs) — topic name/filter matching (`+`/`#`
  wildcards), independent of everything else.
- [`src/ws.rs`](src/ws.rs) — MQTT-over-WebSocket transport adapter, so the
  same `connection.rs` logic drives both raw TCP and WebSocket connections.
- [`src/tls.rs`](src/tls.rs) — builds a `tokio_rustls::TlsAcceptor` from
  `BrokerTlsConfig` (server cert/key, optional mTLS client-CA) — accepted
  TLS streams feed into the same generic `connection.rs` handler too.
- [`src/config.rs`](src/config.rs) — `MqttBrokerConfig`, the pluggable
  `MqttAuthProvider` trait, and the `MqttBrokerEventListener` observer trait,
  all exported across the UniFFI boundary.
- [`src/bin/mqtt-broker.rs`](src/bin/mqtt-broker.rs) — standalone CLI binary.

## Outgoing QoS delivery and limits

For MQTT 5, an unacknowledged outgoing QoS 1/2 PUBLISH or PUBREL is not
retransmitted on the active connection. A persistent session replays outstanding
exchanges on resume, after CONNACK; previously queued PUBLISHes carry DUP=1.
A PUBLISH that never entered the old connection's queue is sent with DUP=0.
MQTT 3.1.1 retains its existing timed retry behavior, capped at five retries,
and also replays outstanding entries on session resume. MQTT 5 respects the
client's connection-specific Receive Maximum for both new and replayed QoS 1/2
PUBLISH packets, while continuing to process control packets when quota is
exhausted; PUBACK, PUBCOMP and failed PUBREC replenish quota.

MQTT 5 permits up to 1,024 outstanding outgoing exchanges per session and
16 MiB of logical PUBLISH topic and payload bytes in those exchanges. PUBREL
entries count towards the exchange limit. The limit excludes encoded buffers,
vector/map overhead, offline messages, socket buffers, other sessions, and
caller-held data; it is not a total-memory bound. A resumed 3.1.1 session that
already exceeds these limits is refused when it attempts to resume as MQTT 5.
There is no timer that discards an outstanding MQTT 5 exchange while connected:
it remains until acknowledgement or session discard.

On an outbound queue failure, MQTT 5 closes the connection and retains an
already-admitted exchange for a persistent-session reconnect. If the in-flight
count/byte limit is reached, the newly attempted delivery is not admitted and
is dropped; its publisher may already have been acknowledged. Replay waits
incrementally for the configured outbound queue and byte budget without blocking
the reader; a capacity wait exceeding 20 seconds closes the connection and
retains admitted exchanges for another resume. If the in-flight window is full,
offline QoS 1/2 messages remain queued until acknowledgements free capacity.
If the configured offline queue is full during this drain, new deliveries are
dropped instead of evicting its already-admitted front. A single queued message larger than the logical byte limit remains queued and
closes each resume attempt because no acknowledgement can make it fit. A clean
session, offline-session
expiry, explicit broker shutdown, or process crash may discard state; there is
no crash durability or unconditional delivery guarantee. These bounds and
behavior are not a full MQTT conformance or security proof.

## Running the CLI binary

```sh
cargo run -p stem-mqtt-broker --bin mqtt-broker -- --bind 0.0.0.0 --port 1883
```

```
Usage: mqtt-broker [OPTIONS]

Options:
      --bind <BIND>              Address to bind the listening socket to [default: 0.0.0.0]
      --port <PORT>               TCP port to listen on [default: 1883]
      --ws-port <WS_PORT>          Also accept MQTT-over-WebSocket connections on this port (needed for browser clients — see demo/web/)
      --allow-anonymous            Allow clients to connect without a username/password
      --max-clients <MAX_CLIENTS>  Maximum simultaneously connected clients (0 = unlimited)
      --log-level <LOG_LEVEL>      Log verbosity: error, warn, info, debug, trace [default: info]
```

Browser clients (and anything else that can't open a raw TCP socket) need
`--ws-port`:

```sh
cargo run -p stem-mqtt-broker --bin mqtt-broker -- --ws-port 8083
```

See [`demo/`](../../demo) for a full browser-based pub/sub demo webpage
that talks to the broker this way.

## Embedding as a library

```rust,no_run
use mqtt_broker::{MqttBroker, MqttBrokerConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = MqttBrokerConfig::new("127.0.0.1", 1883);
    let broker = MqttBroker::new(config);
    broker.start().await?;

    tokio::signal::ctrl_c().await?;
    broker.stop().await?;
    Ok(())
}
```

Plug in authentication and observability by implementing the UniFFI-exported
traits and registering them on the broker/config:

```rust,no_run
# use mqtt_broker::MqttAuthProvider;
struct FixedCreds;
impl MqttAuthProvider for FixedCreds {
    fn authenticate(&self, _client_id: String, username: Option<String>, password: Option<Vec<u8>>) -> bool {
        username.as_deref() == Some("demo") && password.as_deref() == Some(b"demo")
    }
}
```

### Topic authorisation, certificate-bound ids, observing messages

```rust,no_run
# use mqtt_broker::{MqttAuthorizer, MqttMessageObserver, ObservedMessage, TopicAction};
// A client may use only `rig/<its id>/…`. Quick, in memory, no I/O: it runs on the connection's task.
struct OwnTopics;
impl MqttAuthorizer for OwnTopics {
    fn authorize(&self, client_id: String, _action: TopicAction, topic: String) -> bool {
        topic.starts_with(&format!("rig/{client_id}/"))
    }
}
// Every accepted message, with its payload, and the Last Will of a client that died.
struct Telemetry;
impl MqttMessageObserver for Telemetry {
    fn on_message(&self, client_id: String, message: ObservedMessage) {
        println!("{client_id}: {} ({} bytes)", message.topic, message.payload.len());
    }
}
```

Register them with `broker.set_authorizer(..)` and `broker.set_message_observer(..)`. A refused PUBLISH is dropped and, in
MQTT 5.0, acknowledged with reason `0x87` (3.1.1 has no such code: the publisher sees an ordinary acknowledgement); a refused
SUBSCRIBE filter gets `0x87` (`0x80` in 3.1.1); a Last Will on a topic the client may not publish to refuses the CONNECT.
With mutual TLS, `BrokerTlsConfig::bind_client_id = CertClientId::CommonName` (or `DnsName`) makes the client id the one in the verified
certificate; a client that sends an empty id is given it. That makes the id an identity an authorizer can rely on.

## QoS in the bindings

The broker's bindings are self-contained: `QoS` in `MqttBrokerConfig::max_qos` and in the event listener is
the **broker's own** enum (`mqtt_broker::QoS`), with lossless `From` conversions to the client crate's
`mqtt_client::QoS`. In a language that imports both packages you therefore have two `QoS` types — use the
broker's for broker configuration/events and the client's for client calls.

## Limits and robustness

All of these are fields on `MqttBrokerConfig` (and CLI flags on `mqtt-broker`):

| Setting | Default | Effect |
| --- | --- | --- |
| `max_packet_size` / `--max-packet-size` | 1 MiB | A client announcing a bigger packet is disconnected as soon as the header is read — before the body is buffered. |
| `max_outbound_queue` / `--max-outbound-queue` | 4096 | Packets queued per client socket; a slow consumer past this has further deliveries dropped (QoS 1/2 are retried) instead of growing memory without bound. |
| `max_clients` / `--max-clients` | unlimited | Checked atomically; a client taking over its own session doesn't count against it. |
| `redelivery_interval_secs` | 5 | MQTT 3.1.1 timed resend interval for unacked QoS 1/2 deliveries; also controls the offline-expiry sweep. MQTT 5 retries only on session resume. |
| `session_expiry_secs` | 0 (no broker cap) | Administrative offline-session lifetime cap. MQTT 3.1.1 persistent sessions otherwise remain indefinitely; MQTT 5 uses its negotiated per-connection expiry, including the default zero when absent. |

MQTT 5 Clean Start selects whether to resume an existing session, independently
of how long the new session survives disconnect. The client's Session Expiry
Interval defaults to zero when absent; a fresh session with Clean Start and a
nonzero interval can persist. The broker announces a capped CONNECT interval
in CONNACK and honors valid DISCONNECT expiry overrides subject to the broker
cap. A valid DISCONNECT override above that cap is not a protocol error, but
this broker enforces the cap and can therefore expire the session earlier than
the client's requested override. MQTT 5 forbids communicating a replacement
expiry in a server DISCONNECT, so the client receives no new cap notification
for that override. This is an administrative resource policy and an MQTT 5
session-lifetime conformance limitation, not a rejection of invalid input.
Expiry is checked on reconnect as well as by the periodic sweep, so an
expired session and its pending or queued messages cannot be replayed. The
current async Rust client, Blood facade and ordinary blocking client do not
expose a nonzero MQTT 5 expiry option; their MQTT 5 sessions therefore expire
at disconnect unless they provide the property through another API. This is a
compatibility change from the previous broker's implicit persistence.

Behaviour worth knowing: `start()` is all-or-nothing and serialised; `stop()` closes live
connections (without publishing Last Wills) and keeps persistent sessions; dropping a broker stops
it; a client id taken over by a newer connection never disturbs its replacement; an empty client id
with `clean_start = false` is refused; `SIGTERM` shuts the CLI down gracefully. Foreign callbacks that panic or throw
are contained and never kill a connection, and an auth provider that panics means "denied".

## Subscriptions and routing

- **Topic index:** subscriptions live in a topic-level trie, so a PUBLISH finds its subscribers by walking
  the topic's own levels instead of scanning every session's filters.
- **Shared subscriptions:** `$share/<group>/<filter>` delivers each message to **one** member of the group
  (round-robin, preferring connected members); ordinary subscribers still receive everything. Retained
  messages are not replayed to shared subscriptions (MQTT 5 §4.8.2).

## Authentication

- `MqttAuthProvider` — username/password, evaluated once per CONNECT (off the async workers; a panic = denied).
- `MqttEnhancedAuthProvider` — MQTT 5 *enhanced* authentication: a multi-round challenge/response (SCRAM,
  Kerberos, OAuth, …) during CONNECT. The provider's `step(client_id, method, data, round)` returns an
  `EnhancedAuthStep { outcome: Continue | Success | Failure, data }`; the broker relays challenges as AUTH
  packets and returns `data` on success in the CONNACK. A CONNECT naming a method with no provider
  registered is refused (`0x8C`). Legacy `Continue` always sends Authentication Data, including an
  empty property; legacy `Success` omits empty data. For explicit property presence and concurrent
  transcript isolation, prefer `set_enhanced_auth_provider_v2` with `MqttEnhancedAuthProviderV2`:
  its step returns `EnhancedAuthStepV2` with `data: None` (absent) or `Some(empty)` (present-empty).
  Its `attempt_id` is non-reused across broker instances sharing a loaded library instance; it is not
  stable across processes or independently loaded copies. Key transcript state by this ID, not client
  ID. No completion callback is guaranteed after cancellation, timeout or disconnect: provider-owned
  state must have explicit capacity and expiry. The legacy interface does not identify attempts and
  must not assume client ID uniquely identifies a concurrent handshake.
  Methods and duplicate authentication properties are checked at
  CONNECT and continuation AUTH; replacing either provider fences uncommitted results from the old one.
  Provider callbacks run on blocking workers, with at most 1,024 outstanding steps including timed-out
  calls until their closures return; saturation denies. The matching client side preferably uses
  `MqttAuthExchangeFactory`, or the legacy handler and mandatory verifier. Implement and independently review the chosen authentication
  method; the hooks are not a security certification.

## Pull-style events

For runtimes that can't receive callbacks (Dart, Haskell): `enable_event_queue(capacity)` then
`next_event(timeout_ms)` returns a `BrokerEvent` (`ClientConnected`, `ClientDisconnected`,
`MessagePublished`) or `None` on timeout. Oldest events are dropped when the queue is full.

## Foreign-language bindings

Same pattern as `mqtt-client` — Kotlin, Swift, Python, Go, C#, Java, Dart, Node.js and Haskell
(see the [root README](../../README.md#generating-foreign-language-bindings) for which generators
support which features):

```sh
nu ../../scripts/generate_bindings.nu kotlin
```

## Examples

```sh
cargo run -p stem-mqtt-broker --example simple_broker   # bare-minimum embedded broker
cargo run -p stem-mqtt-broker --example auth_broker      # + MqttAuthProvider and MqttBrokerEventListener
cargo run -p stem-mqtt-broker --example tls_broker       # TLS listener on :8883, throwaway self-signed certificate
```

## Testing

```sh
cargo test -p stem-mqtt-broker
```

[`tests/integration.rs`](tests/integration.rs) drives a real `MqttClient`
against a real `MqttBroker` over a loopback TCP socket bound to an
OS-assigned ephemeral port (so tests can run in parallel): QoS 0/1/2
publish/subscribe, retained messages, wildcard subscriptions, unsubscribe,
auth accept/reject, and Last-Will delivery on an ungraceful disconnect.
