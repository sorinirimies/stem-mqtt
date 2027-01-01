# stem-mqtt language guides

stem-mqtt is one Rust implementation (an MQTT 3.1.1 / 5.0 **client** and **broker**) exposed to ten
languages. Every guide below follows the same outline — install, requirements, quick start, client,
broker, authentication, TLS, language notes, building from source, troubleshooting — so you can move
between them. This page holds what is common to all of them.

| Language | Guide | Package | How it is generated | Callbacks |
| --- | --- | --- | --- | :-: |
| Rust | [rust.md](rust.md) | `stem-mqtt-client`, `stem-mqtt-broker` (crates.io) | native | ✅ |
| Python | [python.md](python.md) | `stem-mqtt-client`, `stem-mqtt-broker` (PyPI) | UniFFI (built in) | ✅ |
| Ruby | [ruby.md](ruby.md) | `stem-mqtt-client`, `stem-mqtt-broker` (RubyGems) | UniFFI (built in) | ✅ |
| Node.js | [node.md](node.md) | `stem-mqtt` (npm) | uniffi-bindgen-node-js | ✅ |
| Kotlin | [kotlin.md](kotlin.md) | `stem-mqtt-kotlin` / `stem-mqtt-android` (Maven) | UniFFI (built in) | ✅ |
| Java | [java.md](java.md) | `stem-mqtt-java` (Maven) | uniffi-bindgen-java | ✅ |
| C# | [csharp.md](csharp.md) | `StemMqtt` (NuGet) | uniffi-bindgen-cs | ✅ |
| Go | [go.md](go.md) | `github.com/<owner>/stem-mqtt/go` | uniffi-bindgen-go | ✅ |
| Swift | [swift.md](swift.md) | `StemMqttSwift-<version>.zip` | UniFFI (built in) | ✅ |
| Dart | [dart.md](dart.md) | `stem_mqtt` (pub.dev) | uniffi-dart | ❌ pull-style |
| Haskell | [haskell.md](haskell.md) | `stem-mqtt` (Hackage) | uniffi-bindgen-haskell | ❌ pull-style |
| Elixir / Erlang | [elixir.md](elixir.md) | `stem_mqtt` (Hex) | Rustler NIF, by hand | messages to the owner |
| C | [c.md](c.md) | `bindings-c.zip` + release libraries | uniffi-bindgen-c | ✅ |
| C++ | [cpp.md](cpp.md) | `bindings-cpp.zip` + release libraries | uniffi-bindgen-cpp | ✅ |
| Zig | [zig.md](zig.md) | `bindings-zig.zip` + release libraries | uniffi-bindgen-zig | ✅ |
| Lua | [lua.md](lua.md) | `bindings-lua.zip` + release libraries | uniffi-bindgen-lua | ✅ |

## The model

Each language gets **two components**, a client and a broker, which are separate modules/packages:

- **`MqttClient`** — built from a `ConnectOptions` record. `connect`, `subscribe`, `unsubscribe`,
  `publish`, `disconnect`, `is_connected`.
- **`MqttBroker`** — built from an `MqttBrokerConfig` record. `start`, `stop`, `is_running`,
  `bound_port`, `bound_ws_port`, `bound_tls_port`, `client_count`.

Both are **asynchronous**: in every language the I/O methods return whatever that language uses for
async work (`async`/`await`, `Promise`, `CompletableFuture`, `Task`, `Future`, blocking calls in Go and
Haskell) — see each guide. Both components define their own `QoS` enum (the broker's is not the
client's); where a language imports both, alias or prefix one of them.

Naming follows each language's conventions: the Rust field `keep_alive_secs` is `keep_alive_secs`
(Python, Node), `keepAliveSecs` (Kotlin, Swift, Dart, Java accessors, Go `KeepAliveSecs`),
`KeepAliveSecs` (C#). Optional values are `None` / `undefined` / `null` / `nil` / `Maybe`.

## Receiving messages and events

There are two ways, and every language supports at least one:

| Style | Client | Broker | Languages |
| --- | --- | --- | --- |
| **Callbacks** — implement an interface, the library calls you | `set_message_listener(MqttMessageListener)` | `set_event_listener(MqttBrokerEventListener)`, `set_auth_provider`, `set_enhanced_auth_provider` | all except Dart and Haskell |
| **Pull-style** — poll a queue | `enable_message_queue(capacity)` then `next_message(timeout_ms)` | `enable_event_queue(capacity)` then `next_event(timeout_ms)` | all (the only option in Dart and Haskell) |

Why Dart and Haskell can't take callbacks: Dart's VM aborts when Rust invokes a Dart callback from one
of its own threads, and the Haskell generator exposes callback interfaces only as opaque handles.
`next_message` / `next_event` return nothing (`null` / `Nothing`) when the timeout passes. Auth
providers can't be written in those two languages — use the **pull-style auth queue** instead:
`enable_auth_queue(capacity)`, then loop on `next_auth_request(timeout_ms)` and answer each request with
`resolve_auth_request(id, allow)`. An unanswered request is denied after 10 seconds.

## `ConnectOptions` (client)

| Field | Meaning |
| --- | --- |
| `host`, `port` | broker address |
| `client_id` | unique per connected client |
| `version` | `V311` or `V5` |
| `clean_start` | MQTT 3.1.1 "clean session" / 5.0 "clean start" |
| `keep_alive_secs` | ping interval, `0` disables |
| `username`, `password` | optional credentials (`password` is bytes) |
| `will` | optional `WillOptions { topic, payload, qos, retain }` published by the broker if the client vanishes |
| `connect_timeout_secs` | TCP + CONNACK timeout |
| `operation_timeout_secs` | per-attempt wait for a QoS 1/2 handshake step; `0` = 15 s. A publish retries 3 times, so the worst case is 4× this |
| `auto_reconnect`, `reconnect_backoff_secs`, `reconnect_max_backoff_secs` | opt-in reconnect with exponential backoff; subscriptions are replayed (`0` = defaults 1 s / 30 s) |
| `tls` | optional `TlsOptions` (see below) |
| `max_packet_size` | largest packet accepted from the broker; `0` = protocol maximum |
| `auth_method`, `auth_data` | MQTT 5 enhanced authentication (needs `V5`) |

The last three (`max_packet_size`, `auth_method`, `auth_data`) can be left out in Python, Kotlin, Swift,
C#, Dart and Go (zero values); Java, Node and Haskell take every field explicitly (`0` / none).

## `MqttBrokerConfig` (broker)

| Field | Meaning |
| --- | --- |
| `bind_address`, `port` | TCP listener; `port = 0` picks a free port (read it with `bound_port()`) |
| `ws_port` | optional MQTT-over-WebSocket listener (`Some(0)` = free port) |
| `allow_anonymous` | with no auth provider set: `true` admits everyone, `false` refuses everyone |
| `max_clients` | `0` = unlimited |
| `max_qos` | highest QoS granted on SUBSCRIBE |
| `max_retained_messages`, `max_queued_per_client` | in-memory limits; `0` = unlimited |
| `redelivery_interval_secs` | resend un-acked QoS 1/2 packets; `0` = 5 s |
| `tls` | optional `BrokerTlsConfig { port, cert_pem, key_pem, client_ca_pem, bind_client_id, tls_only }` |
| `max_packet_size`, `max_outbound_queue` | hardening limits; `0` = defaults (1 MiB / 4096) |
| `session_expiry_secs` | discard offline persistent sessions after this long; `0` = never |

## Delivery results and errors

- `connect` returns `ConnectResult { session_present, reason_code }`; `subscribe` returns
  `SubscribeResult { reason_code }` — a code below `0x80` means the subscription was granted.
- A refused connection throws/returns an error: MQTT 5 reason `0x86` is "bad user name or password".
- Client errors (`MqttError`): `MalformedPacket`, `Protocol` (e.g. publishing to a wildcard topic),
  `Io`, `ConnectionRefused`, `NotConnected`, `PacketTooLarge`, `AlreadyConnected`, `Timeout`,
  `Session`. Broker errors (`MqttBrokerError`): `AlreadyRunning`, `Io`, `Tls`.
- Broker events (`BrokerEvent`, pull-style) are `ClientConnected { client_id }`,
  `ClientDisconnected { client_id, reason }`, `MessagePublished { client_id, topic, qos }`.

## Authentication

1. **Built in** — `allow_anonymous`, used when no provider is set: `true` admits everyone, `false`
   refuses everyone. A username is **not** verified (there is nothing to check it against), so it
   grants nothing on its own.
2. **Pull-style auth queue** — for Dart and Haskell (works everywhere): each CONNECT becomes an
   `AuthRequest { id, client_id, username, password }` you pull with `next_auth_request(timeout_ms)` and
   answer with `resolve_auth_request(id, allow)`. Fails closed: no answer within 10 s, a full queue, or
   disabling the queue all deny. Used when no provider callback is set; takes precedence over
   `allow_anonymous`.
3. **Provider callback** — `MqttAuthProvider.authenticate(client_id, username, password) -> bool`,
   evaluated once per CONNECT; it always makes the final decision when set.
4. **Enhanced authentication (MQTT 5)** — a multi-round challenge/response (SCRAM, Kerberos, OAuth,
   …). The client sets `auth_method` and an `MqttAuthExchange` that supplies per-attempt initial data,
   receives presence-aware challenges and validates server-final data before connect succeeds. The legacy
   handler/verifier pair remains available for manual connections but collapses absent/empty challenges;
   static initial data is single-use per client, and auto-reconnect requires an exchange. The
   preferred client registration uses `MqttAuthExchangeFactory`, which must return a fresh, independent
   exchange on each attempt. Do not share a stateful direct exchange between clients. The broker's
   presence-aware `MqttEnhancedAuthProviderV2` receives a non-reused attempt ID and returns
   `EnhancedAuthStepV2` with optional data; use the ID to isolate concurrent transcripts and bound
   and expire provider-owned state. The original provider remains available with its legacy empty-data
   semantics. A CONNECT naming an authentication method is refused unless a provider is registered.
   Hooks do not implement or certify the method; the verifier must enforce its full transcript and
   missing-data rules.

## TLS

Everything is PEM **bytes**, not file paths, so it behaves identically in every language.

- Client: `TlsOptions { ca_cert_pem, client_cert_pem, client_key_pem, insecure_skip_certificate_verification }`.
  Leaving all of them empty trusts the bundled Mozilla roots. Set `ca_cert_pem` for a private CA,
  the client pair for mutual TLS. `insecure_skip_certificate_verification` is for local development only.
- Broker: `BrokerTlsConfig { port, cert_pem, key_pem, client_ca_pem }` adds an `mqtts` listener next to
  the plain one (`tls_only` leaves the plain one out); `client_ca_pem` turns on mutual TLS.
- TLS is pure Rust (`rustls`); there is no OpenSSL dependency.

## Shared subscriptions

Subscribe to `$share/<group>/<filter>`: the broker delivers each matching message to exactly one
member of the group, round-robin. Plain subscribers on the same filter still get every message.

## Native libraries

Every package contains or compiles the same Rust core, which is why a Rust toolchain or a prebuilt
`libmqtt_client` / `libmqtt_broker` shows up in some guides:

| Language | Native library |
| --- | --- |
| Node, Java, Ruby | one package per platform (npm optional dependency, Maven classifier jar, platform gem): Linux x86_64/aarch64, macOS x86_64/arm64, Windows x86_64 |
| Python | one wheel per platform the release built |
| Kotlin, C# | bundled in the package for the platforms the release built (Linux x86_64 for the JVM jar and NuGet; Android AAR has four ABIs) |
| Elixir / Erlang | the precompiled NIF for your target, downloaded at compile time |
| Swift | XCFrameworks inside the zip (macOS, iOS, simulator) |
| Dart, Haskell | built from the bundled Rust sources at install time (needs `cargo`) |
| Go | installed separately (release assets or `cargo build --release`) and found with `CGO_LDFLAGS` |
| Rust | it *is* the library |

## A complete example per language

Each language has an end-to-end test that runs on every push, against real sockets: a broker with an
auth provider and an event listener, a QoS 1 publish received through a callback, a bad login
refused, and the broker events observed. They are the most reliable reference for the exact API in
that language: [`tests/bindings/`](../../tests/bindings).
