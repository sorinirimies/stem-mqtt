# stem-mqtt (Haskell)

MQTT 3.1.1 / 5.0 client **and broker**, with a Rust core, via generated
[UniFFI](https://mozilla.github.io/uniffi-rs/) bindings.

```haskell
import qualified UniFFI.MqttBroker as Broker
import qualified UniFFI.MqttClient as Client
```

A complete broker + client round trip (publish, subscribe, pull-style receive, enhanced auth) is in
[`tests/bindings/haskell/Main.hs`](https://github.com/sorinirimies/stem-mqtt/blob/main/tests/bindings/haskell/Main.hs).

* **Requires a Rust toolchain** (`cargo`): the package builds its bundled Rust sources at install time.
* **Callbacks:** generated Haskell bindings can't implement Rust callback interfaces, so use
  `mqttClientEnableMessageQueue`/`mqttClientNextMessage` and `mqttBrokerEnableEventQueue`/`mqttBrokerNextEvent`.
* **MQTT 5 enhanced auth:** the Haskell-specific build replaces the unrepresentable foreign
  exchange-factory export with client and broker decision queues. Enable
  `mqttClientHaskellConfigureEnhancedAuthQueue` or `mqttBrokerHaskellConfigureEnhancedAuthQueue`
  and service the corresponding `...NextEnhancedAuthRequest` and `...ResolveEnhancedAuthRequest`
  methods concurrently with connection attempts. The application must implement and verify its
  authentication method, isolate transcripts by attempt ID, bound and expire its own state, and
  deny failures; IDs are correlation values, not secrets. Decisions expire, cannot be reused, and
  configuration changes cancel in-flight decisions. Verification requires absent output data.
  The client queue permits one attempt; broker queue capacity is capped at 1,024. Full queues and
  timeouts fail closed. See the [Haskell guide](https://github.com/sorinirimies/stem-mqtt/blob/main/packaging/haskell/README.md).
* The generated Haskell requires the matching Haskell-adapted Rust library; ordinary native
  builds have different UniFFI metadata. This package bundles the matching sources.
* Bundles `UniFFI.Runtime` from [uniffi-bindgen-haskell](https://github.com/mercury/uniffi-bindgen-haskell)
  (Apache-2.0, see `LICENSE.uniffi-runtime`).

Source and issues: <https://github.com/sorinirimies/stem-mqtt>
