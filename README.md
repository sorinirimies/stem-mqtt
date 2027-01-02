# stem-mqtt

**MQTT 3.1.1 and 5.0 client, broker and wire codec in Rust.** Embed the broker or run it as a standalone binary. Use the async client with Tokio or the blocking client with a custom transport.

[Quick start](#quick-start-rust) · [Installation](#installation) · [Run a broker](#running-the-broker) · [Language bindings](#generating-foreign-language-bindings) · [Blood bindings](#blood-bindings)

[![CI](https://github.com/sorinirimies/stem-mqtt/actions/workflows/ci.yml/badge.svg)](https://github.com/sorinirimies/stem-mqtt/actions/workflows/ci.yml)
[![Audit](https://github.com/sorinirimies/stem-mqtt/actions/workflows/security.yml/badge.svg)](https://github.com/sorinirimies/stem-mqtt/actions/workflows/security.yml)
[![Fuzz](https://github.com/sorinirimies/stem-mqtt/actions/workflows/fuzz.yml/badge.svg)](https://github.com/sorinirimies/stem-mqtt/actions/workflows/fuzz.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)
[![MSRV](https://img.shields.io/badge/rust-1.75%2B-orange.svg)](Cargo.toml)
[![downloads](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fdownloads.json)](https://crates.io/users/sorinirimies)

| Package | Version | Downloads | Docs |
| --- | --- | --- | --- |
| `stem-mqtt-proto` | [![v](https://img.shields.io/crates/v/stem-mqtt-proto.svg)](https://crates.io/crates/stem-mqtt-proto) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fcrates-stem-mqtt-proto.json)](https://crates.io/crates/stem-mqtt-proto) | [![docs.rs](https://img.shields.io/docsrs/stem-mqtt-proto)](https://docs.rs/stem-mqtt-proto) |
| `stem-mqtt-client-blocking` | [![v](https://img.shields.io/crates/v/stem-mqtt-client-blocking.svg)](https://crates.io/crates/stem-mqtt-client-blocking) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fcrates-stem-mqtt-client-blocking.json)](https://crates.io/crates/stem-mqtt-client-blocking) | [![docs.rs](https://img.shields.io/docsrs/stem-mqtt-client-blocking)](https://docs.rs/stem-mqtt-client-blocking) |
| `stem-mqtt-client` | [![v](https://img.shields.io/crates/v/stem-mqtt-client.svg)](https://crates.io/crates/stem-mqtt-client) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fcrates-stem-mqtt-client.json)](https://crates.io/crates/stem-mqtt-client) | [![docs.rs](https://img.shields.io/docsrs/stem-mqtt-client)](https://docs.rs/stem-mqtt-client) |
| `stem-mqtt-broker` | [![v](https://img.shields.io/crates/v/stem-mqtt-broker.svg)](https://crates.io/crates/stem-mqtt-broker) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fcrates-stem-mqtt-broker.json)](https://crates.io/crates/stem-mqtt-broker) | [![docs.rs](https://img.shields.io/docsrs/stem-mqtt-broker)](https://docs.rs/stem-mqtt-broker) |
| `stem-mqtt-client (PyPI)` | [![v](https://img.shields.io/pypi/v/stem-mqtt-client.svg)](https://pypi.org/project/stem-mqtt-client/) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fpypi-stem-mqtt-client.json)](https://pypi.org/project/stem-mqtt-client/) | [guide](docs/languages/python.md) |
| `stem-mqtt-broker (PyPI)` | [![v](https://img.shields.io/pypi/v/stem-mqtt-broker.svg)](https://pypi.org/project/stem-mqtt-broker/) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fpypi-stem-mqtt-broker.json)](https://pypi.org/project/stem-mqtt-broker/) | [guide](docs/languages/python.md) |
| `stem-mqtt (npm)` | [![v](https://img.shields.io/npm/v/stem-mqtt.svg)](https://www.npmjs.com/package/stem-mqtt) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fnpm-stem-mqtt.json)](https://www.npmjs.com/package/stem-mqtt) | [guide](docs/languages/node.md) |
| `StemMqtt (NuGet)` | [![v](https://img.shields.io/nuget/v/StemMqtt.svg)](https://www.nuget.org/packages/StemMqtt) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fnuget-StemMqtt.json)](https://www.nuget.org/packages/StemMqtt) | [guide](docs/languages/csharp.md) |
| `stem_mqtt (Hex)` | [![v](https://img.shields.io/hexpm/v/stem_mqtt.svg)](https://hex.pm/packages/stem_mqtt) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fhex-stem_mqtt.json)](https://hex.pm/packages/stem_mqtt) | [HexDocs](https://hexdocs.pm/stem_mqtt) · [guide](docs/languages/elixir.md) |
| `stem-mqtt-client (RubyGems)` | [![v](https://img.shields.io/gem/v/stem-mqtt-client.svg)](https://rubygems.org/gems/stem-mqtt-client) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fgem-stem-mqtt-client.json)](https://rubygems.org/gems/stem-mqtt-client) | [guide](docs/languages/ruby.md) |
| `stem-mqtt-broker (RubyGems)` | [![v](https://img.shields.io/gem/v/stem-mqtt-broker.svg)](https://rubygems.org/gems/stem-mqtt-broker) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fgem-stem-mqtt-broker.json)](https://rubygems.org/gems/stem-mqtt-broker) | [guide](docs/languages/ruby.md) |
| `stem_mqtt (pub.dev)` | [![v](https://img.shields.io/pub/v/stem_mqtt.svg)](https://pub.dev/packages/stem_mqtt) | [![d](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsorinirimies%2Fstem-mqtt%2Fbadges%2Fpub-stem_mqtt.json)](https://pub.dev/packages/stem_mqtt) | [API docs](https://pub.dev/documentation/stem_mqtt/latest/) · [guide](docs/languages/dart.md) |
| `stem-mqtt-kotlin` (Maven) | [![v](https://img.shields.io/maven-central/v/io.github.sorinirimies.stemmqtt/stem-mqtt-kotlin.svg)](https://central.sonatype.com/artifact/io.github.sorinirimies.stemmqtt/stem-mqtt-kotlin) | — | [guide](docs/languages/kotlin.md) |
| `stem-mqtt-java` (Maven) | [![v](https://img.shields.io/maven-central/v/io.github.sorinirimies.stemmqtt/stem-mqtt-java.svg)](https://central.sonatype.com/artifact/io.github.sorinirimies.stemmqtt/stem-mqtt-java) | — | [guide](docs/languages/java.md) |

Downloads are cached daily, so a registry outage shows the last known count. The badge at the top sums every package. Counts are all-time totals, except PyPI and pub.dev (last month), npm (last year) and Maven Central (no counts published).

## Quick start (Rust)

```sh
cargo add stem-mqtt-client stem-mqtt-broker anyhow
cargo add tokio --features full
```

An embedded broker and a client talking to each other:

```rust,no_run
use mqtt_broker::{MqttBroker, MqttBrokerConfig};
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Broker on a free local port.
    let broker = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    broker.start().await?;
    let port = broker.bound_port().expect("bound");

    // Client (MQTT 5; use MqttVersion::V311 for 3.1.1).
    let client = MqttClient::new(ConnectOptions::new("127.0.0.1", port, "my-client-id", MqttVersion::V5));
    client.connect().await?;
    client.subscribe("stem/demo".into(), QoS::AtLeastOnce).await?;
    client.publish("stem/demo".into(), b"hello".to_vec(), QoS::AtLeastOnce, false).await?;

    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}
```

Just want a broker? `cargo install stem-mqtt-broker && mqtt-broker --port 1883`
(see [Running the broker](#running-the-broker)).

Need only the wire format (for firmware, a proxy, a test tool)? [`stem-mqtt-proto`](crates/mqtt-proto/README.md)
is the runtime-free codec the client and broker are built on: no async runtime, no TLS, no sockets.

Runnable examples (the `mqtt-client` ones need a broker already running):

```sh
cargo run -p stem-mqtt-broker --example simple_broker
cargo run -p stem-mqtt-client --example pub_sub
cargo run -p stem-mqtt-client --example will_and_retain
cargo run -p stem-mqtt-client --example mqtt_versions          # MQTT 3.1.1 + 5.0 on the same broker
cargo run -p stem-mqtt-client --example topics                 # topic hierarchies, `+` / `#` wildcards
cargo run -p stem-mqtt-client --example long_lived_connection  # persistent connection, keep-alive
cargo run -p stem-mqtt-client --example shared_subscriptions   # $share/<group>/… round-robin work queue
cargo run -p stem-mqtt-broker --example auth_broker            # then, in another terminal:
cargo run -p stem-mqtt-client --example auth_client            # one login rejected, one accepted
```

Full crate docs: [`crates/mqtt-proto`](crates/mqtt-proto/README.md),
[`crates/mqtt-client`](crates/mqtt-client/README.md),
[`crates/mqtt-broker`](crates/mqtt-broker/README.md).

## Preview

**Publish / subscribe**

![Publish / subscribe](examples/vhs/generated/pub-sub-demo.gif)

The `mqtt-broker` CLI, then the `pub_sub` example against it: a full publish/subscribe round trip.

<details>
<summary>More demos: protocol versions, wildcards, shared subscriptions, will and retain, auth, long-lived connections, TLS</summary>

**MQTT 3.1.1 and 5.0 side by side**

![MQTT 3.1.1 and 5.0 side by side](examples/vhs/generated/mqtt-versions-demo.gif)

Two clients on different protocol versions share one broker, each publishing and both receiving both messages — the version is negotiated per connection, not per broker.

**Topics and wildcards**

![Topics and wildcards](examples/vhs/generated/topics-demo.gif)

An exact topic, a `+` single-level and a `#` multi-level filter watch the same topic tree; four publishes show which filter catches which message.

**Shared subscriptions**

![Shared subscriptions](examples/vhs/generated/shared-subscriptions-demo.gif)

Three workers join `$share/workers/jobs/#` and split nine jobs round-robin, three each, while an ordinary subscriber on the same topics still sees all nine.

**Retained messages and Last Will**

![Retained messages and Last Will](examples/vhs/generated/will-and-retain-demo.gif)

A subscriber that arrives after a retained publish still receives it; when a client vanishes without DISCONNECT, the broker publishes its will.

**Authentication**

![Authentication](examples/vhs/generated/auth-demo.gif)

A pluggable auth provider rejects two wrong logins and accepts the right one; the broker's own log then shows every decision and connection.

**Long-lived connection**

![Long-lived connection](examples/vhs/generated/long-lived-connection-demo.gif)

One connection held open across several keep-alive intervals with a heartbeat every two seconds — the shape of a background service or IoT device.

**TLS**

![TLS](examples/vhs/generated/tls-demo.gif)

The blocking client over TLS (`stem-mqtt-client-blocking`, feature `rustls`) against a broker with a TLS listener and a throwaway self-signed certificate: without the broker's CA the certificate is refused, with it a subscriber receives what a publisher sends.

</details>

Recorded with [VHS](https://github.com/charmbracelet/vhs): `just vhs-tape <name>` or `just vhs-all`
(tapes in [`examples/vhs`](examples/vhs); each tape runs the example of the same name, except `tls-demo`, which runs the `tls_broker` and `mqtts` examples). A tape builds first, then records only the command that matters: short hidden shell functions (`demo`, `mqtts`) stand in for the long `cargo run` lines.

## Installation

Every published package is prefixed `stem-mqtt-` (`mqtt-client` / `mqtt-broker` are taken by unrelated
projects on crates.io and PyPI; `stem-mqtt-proto` is a Rust-only crate, with no foreign-language package); import names in code are unchanged. A package is available once a
release has published it to that registry.

| Language | Install | Guide |
| --- | --- | --- |
| **Rust** | `cargo add stem-mqtt-client stem-mqtt-broker` | [rust.md](docs/languages/rust.md) |
| Python | `pip install stem-mqtt-client stem-mqtt-broker` | [python.md](docs/languages/python.md) |
| Node.js | `npm i stem-mqtt` | [node.md](docs/languages/node.md) |
| Kotlin (JVM/Android) | `stem-mqtt-kotlin` on Maven Central | [kotlin.md](docs/languages/kotlin.md) |
| Java (JDK 22+) | `stem-mqtt-java` on Maven Central | [java.md](docs/languages/java.md) |
| C# | `dotnet add package StemMqtt` | [csharp.md](docs/languages/csharp.md) |
| Go | `go get github.com/sorinirimies/stem-mqtt/go` | [go.md](docs/languages/go.md) |
| Dart | `dart pub add stem_mqtt` | [dart.md](docs/languages/dart.md) |
| Haskell | `cabal install stem-mqtt` | [haskell.md](docs/languages/haskell.md) |
| Elixir / Erlang | `{:stem_mqtt, "~> 0.5"}` (Hex) | [elixir.md](docs/languages/elixir.md) |
| Ruby | `gem install stem-mqtt-client stem-mqtt-broker` | [ruby.md](docs/languages/ruby.md) |
| Swift | `StemMqttSwift-<version>.zip` from the GitHub Release | [swift.md](docs/languages/swift.md) |
| C | sources zip from the GitHub Release | [c.md](docs/languages/c.md) |
| C++ | sources zip from the GitHub Release | [cpp.md](docs/languages/cpp.md) |
| Zig | sources zip from the GitHub Release | [zig.md](docs/languages/zig.md) |
| Lua | sources zip from the GitHub Release | [lua.md](docs/languages/lua.md) |

Every language gets a client and a broker. Imports, full coordinates and a complete example are in each guide. Each guide covers requirements, a complete example, the API, authentication, TLS, building from source and troubleshooting: [`docs/languages/`](docs/languages/README.md).

Callbacks are available everywhere except Dart and Haskell, which use the
[pull-style API](docs/languages/README.md#receiving-messages-and-events).

## Features

**Protocol**

| | |
| --- | --- |
| **MQTT 3.1.1 and 5.0** | One codec, version negotiated per connection (`MqttVersion::V311` / `V5`). |
| **QoS 0, 1, 2** | Full exactly-once handshake (PUBLISH → PUBREC → PUBREL → PUBCOMP) with real DUP=1 redelivery on timeout, client and broker side. |
| **Retained, Will, keep-alive** | Retained messages, Last Will and Testament, keep-alive pings and timeout detection. |
| **Shared subscriptions** | `$share/<group>/<filter>`: one delivery per group, round-robin, via a topic-trie index (no per-publish scan of sessions). |
| **Session expiry** | `session_expiry_secs` for persistent sessions that never return. |

**Transport and security**

| | |
| --- | --- |
| **TLS** | Pure-Rust `rustls` on client and broker: custom CA, mutual TLS, no OpenSSL. The blocking client has it too ([details](crates/mqtt-client-blocking#securing-a-client)). |
| **WebSocket** | `--ws-port` serves MQTT-over-WebSocket next to raw TCP, so browsers connect directly (see [`demo/`](demo)). |
| **Topic authorisation** | `MqttAuthorizer`: a quick yes/no per PUBLISH, per SUBSCRIBE filter and per Last Will, so a client reaches only its own topics (refused with reason 0x87). |
| **Certificate-bound client id** | With mutual TLS, `BrokerTlsConfig::bind_client_id` ties the MQTT client id to the verified certificate's common name or DNS name: no client can take another's id. |
| **Authentication** | Pluggable username/password (`MqttAuthProvider`) and MQTT 5 enhanced-auth callback hooks (`MqttEnhancedAuthProvider`, `MqttAuthExchange`, or the legacy handler/verifier pair); see the security note below. |

**Enhanced-auth security:** the client now requires an explicit verifier for
server-final data, including after reconnect, and both endpoints check
method consistency. Enhanced-auth auto-reconnect requires an `MqttAuthExchange`
(directly or through `MqttAuthExchangeFactory`), which obtains initial data on
every attempt; static initial data is single-use
per client instance. Existing enhanced-auth clients must register a verifier or
exchange. The application must generate any required fresh nonces and validate
its full method-specific transcript, including missing server-final data; these
hooks are not a security certification. A stateful exchange must not be shared
between clients; a factory must return an independent exchange for each attempt.
The presence-aware broker provider exposes attempt IDs for transcript isolation;
provider-owned state still needs capacity limits and expiry. See the client and
broker READMEs for limitations.

**Client and broker**

| | |
| --- | --- |
| **Auto-reconnect** | Opt in with `ConnectOptions::auto_reconnect`: exponential backoff, subscriptions replayed after reconnect. |
| **Event observation** | `MqttBrokerEventListener` for connections and messages; `MqttMessageObserver` sees every accepted message with its payload (and a Last Will), so a program that embeds the broker needs no client of its own. |
| **Pull-style API** | For runtimes without callbacks (Dart, Haskell): `enable_message_queue` / `next_message` on the client, `enable_event_queue` / `next_event` on the broker. |

**Packaging**

| | |
| --- | --- |
| **Runtime-free codec** | `stem-mqtt-proto` covers every control packet incl. MQTT 5 AUTH; no async runtime, no sockets, fine on a microcontroller. |
| **Blocking client** | `stem-mqtt-client-blocking` runs on any `std::io` transport, including ESP32 with ESP-IDF. |
| **16 languages** | Client and broker in each, via UniFFI and Rustler. See [Installation](#installation) and [bindings](#generating-foreign-language-bindings). |

**Quality**

- **Hardened by default**: packet-size limits, bounded per-client send queues, credential-redacting `Debug`, foreign callbacks that can't crash I/O tasks.
- **Fuzzed decoder**: randomised tests in every build plus `cargo-fuzz` targets in [`fuzz/`](fuzz).
- **Runtime-tested bindings**: every language runs against a real broker in CI. See `CHANGELOG.md`.

## Running the broker

```sh
cargo install stem-mqtt-broker                 # or: cargo run -p stem-mqtt-broker --bin mqtt-broker --
mqtt-broker --bind 0.0.0.0 --port 1883 --ws-port 8083 --allow-anonymous
```

| Option | Meaning |
| --- | --- |
| `--bind`, `--port` | TCP listener (default `0.0.0.0:1883`) |
| `--ws-port` | also accept MQTT-over-WebSocket (browser clients) |
| `--allow-anonymous` | accept clients without credentials |
| `--max-clients` | connection limit (0 = unlimited) |
| `--log-level` | `error` … `trace` (default `info`) |

Pre-built Linux and Windows `mqtt-broker` binaries are attached to every release.

### Demos

```sh
docker compose up --build        # broker (TCP + WS) + a browser client at http://localhost:8090
just demo-dashboard              # broker + the Rust/Topcoat web dashboard (multi-client, live feed) on :3000
```

[`demo/README.md`](demo/README.md) covers the plain-binaries path; [`packaging/k8s`](packaging/k8s/README.md)
has a one-Pod and a Deployment + Service Kubernetes demo.

## Workspace layout

| Path | Description |
| --- | --- |
| [`crates/mqtt-proto`](crates/mqtt-proto) | The MQTT 3.1.1 / 5.0 wire codec (`stem-mqtt-proto`): pure and synchronous, no async runtime, TLS or UniFFI. Shared by the client and the broker. |
| [`crates/mqtt-client-blocking`](crates/mqtt-client-blocking) | The **blocking** client over any `std::io` transport, built on the codec: no async runtime, runs on an ESP32 with ESP-IDF `std`; optional `rustls` TLS for PCs. The small counterpart of `mqtt-client`. |
| [`crates/mqtt-client`](crates/mqtt-client) | Async, `tokio`-based MQTT client; re-exports the codec as `mqtt_client::protocol`. |
| [`crates/mqtt-broker`](crates/mqtt-broker) | Standalone broker (library + `mqtt-broker` CLI), built on the same codec. |
| [`demo/`](demo) | Browser client (`web/`) and a Rust + Topcoat dashboard (`dashboard/`). |
| [`tests/bindings`](tests/bindings) | One end-to-end smoke test per language, run by `scripts/test_bindings.nu`. |
| [`packaging/`](packaging) | Per-language package templates, Dockerfile and Kubernetes manifests. |
| [`scripts/`](scripts) | Nushell scripts for bindings, packaging, publishing and releases (tested in `scripts/tests`). |
| [`fuzz/`](fuzz) | `cargo-fuzz` targets (on `stem-mqtt-proto`): packet decoder, encode/decode round-trip, chunked reads, varint/strings, PUBLISH, topic matching (`just fuzz <target>`). |

`stem-mqtt-proto` is the shared foundation: a pure, synchronous codec with no networking or async
dependencies. The client re-exports it as `mqtt_client::protocol` / `mqtt_client::error` (the paths are
unchanged) and declares `QoS`, `MqttVersion` and `MqttError` to UniFFI as remote types, so the generated
bindings keep their shape. Publish order: `stem-mqtt-proto`, then `stem-mqtt-client`, then `stem-mqtt-broker`.

## Generating foreign-language bindings

Everything is driven by [Nushell](https://www.nushell.sh/) scripts; the generator
table (languages, pinned generator versions, required UniFFI release, registry)
lives in one file, [`scripts/bindings/spec.nu`](scripts/bindings/spec.nu).

```sh
nu scripts/generate_bindings.nu kotlin            # kotlin | swift | python (built into UniFFI)
nu scripts/install_bindgens.nu                    # install the pinned third-party generators
nu scripts/generate_bindings.nu go mqtt-broker    # go | csharp | java | dart | node | haskell | c | cpp | zig | lua
just bindings-all                                 # or: just bindings-third-party
```

| Language | Generator | Runtime-tested |
| --- | --- | :-: |
| Kotlin | UniFFI (built in) | Gradle packaging test in CI |
| Swift | UniFFI (built in) | ✅ client + broker + all callbacks |
| Python | UniFFI (built in) | ✅ client + broker + all callbacks |
| Go | [uniffi-bindgen-go](https://github.com/NordSecurity/uniffi-bindgen-go) | ✅ client + broker + all callbacks |
| C# | [uniffi-bindgen-cs](https://github.com/NordSecurity/uniffi-bindgen-cs) | ✅ client + broker + all callbacks |
| Java (JDK 22+) | [uniffi-bindgen-java](https://github.com/IronCoreLabs/uniffi-bindgen-java) | ✅ client + broker + all callbacks |
| Dart | [uniffi-dart](https://github.com/acterglobal/uniffi-dart) | ✅ client + broker through the pull-style API ¹ |
| Node.js | [uniffi-bindgen-node-js](https://github.com/criccomini/uniffi-bindgen-node-js) | ✅ client + broker + all callbacks |
| Haskell | [uniffi-bindgen-haskell](https://github.com/mercury/uniffi-bindgen-haskell) + [our patch](packaging/haskell) (PR [#3](https://github.com/mercury/uniffi-bindgen-haskell/pull/3)) ² | ✅ client + broker through the pull-style API ¹ |
| C | [uniffi-bindgen-c](https://github.com/sorinirimies/uniffi-bindgen-c) | ✅ client + broker + all callbacks |
| C++ | [uniffi-bindgen-cpp](https://github.com/sorinirimies/uniffi-bindgen-cpp) | ✅ client + broker + all callbacks |
| Zig | [uniffi-bindgen-zig](https://github.com/sorinirimies/uniffi-bindgen-zig) | ✅ client + broker + all callbacks |
| Lua | [uniffi-bindgen-lua](https://github.com/sorinirimies/uniffi-bindgen-lua) ³ | ✅ client + broker + all callbacks |
| [Blood](#blood-bindings) | [uniffi-bindgen-blood](https://github.com/sorinirimies/uniffi-bindgen-blood) | ✅ client + broker + codec on Linux x86-64 |

¹ Dart and Haskell can't implement foreign callbacks; they use the [pull-style API](docs/languages/README.md#receiving-messages-and-events).
² Haskell uses our patched generator, proposed upstream. ³ Lua needs uniffi-bindgen-lua 0.1.2 or later.
Details: [docs/binding-generators.md](docs/binding-generators.md).

C, C++, Zig and Lua ship as sources (`bindings-<language>.zip` on each release) to compile into your program and link against the `mqtt-client-` / `mqtt-broker-<version>-<target>` archives.

Each language has one generator, and each component is self-contained (the broker owns its own `QoS` enum), so every language gets a standalone client and broker. Third-party generators pin different UniFFI releases, so `generate_bindings.nu` builds each in a scratch workspace under `target/uniffi-<version>/` and never touches yours.

### Blood bindings

`stem_mqtt` is a released [Blood](https://github.com/anomalyco/blood) package backed by the Rust MQTT 3.1.1 and 5.0 client, broker, and packet codec. The standard socket APIs cover QoS 0–2, MQTT 5 session expiry, TCP, TLS/mTLS, and broker-side WebSockets. Messages and events use pull queues rather than foreign callbacks.

On Linux x86-64 the install is one command once the native archive is published: Blood fetches a verified static archive, so there is nothing to build or put on the loader path.

```sh
blood pkg add github:sorinirimies/stem-mqtt@<tag> --path packages/blood/stem_mqtt --name stem_mqtt --allow-ffi
```

On glibc Linux x86-64, Blood fetches and verifies the native archive automatically. Follow the [installation guide](packages/blood/stem_mqtt/README.md) to add `stem_mqtt` as a regular project dependency without a Cargo build or linker setup. The release gate tests real sockets and package consumers with Blood 0.0.30.

Application-owned transports are separate: `BridgeClient` supports QoS 0–1, while the opt-in QoS 2 recovery APIs and queued enhanced authentication remain experimental. See [coverage and limitations](docs/blood-bindings-status.md).

### Do the bindings actually work?

```sh
nu scripts/test_bindings.nu            # every language (missing toolchains are skipped)
nu scripts/test_bindings.nu go java --strict
just test-bindings go
```

For each language this builds the native libraries, generates the bindings, stages a
scratch project with the smoke test from [`tests/bindings/<language>/`](tests/bindings) and runs
it against real sockets: start a broker, subscribe, publish QoS 1, receive it through a *foreign*
callback, refuse a bad client through a *foreign* auth callback, observe connections through a
*foreign* event listener, stop. Languages that can't do callbacks run a reduced scenario (see the
header of each test). Verdicts: `PASS`, `FAIL`, `SKIP` (toolchain missing). CI runs the same command for every
language on every push, and each package is built and installed the way a user would before it is released.
Maintainer docs: [development](docs/development.md) · [publishing](docs/publishing.md).

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT license](LICENSE) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
