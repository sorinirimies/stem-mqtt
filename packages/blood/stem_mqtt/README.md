# stem_mqtt — experimental Blood bindings

This library is a **partial, unstable** Blood facade over the Rust `stem-mqtt`
client and broker, not a native Blood implementation and not full Rust API
parity. Only Linux x86-64 has been exercised; the source package alone does
not include its Rust shared library. See [the facade guide](../../../crates/mqtt-blood-facade/README.md)
and [coverage and limitations](../../../docs/blood-bindings-status.md) before use.

Direct foreign callbacks, the generic blocking-client Rust trait and a
WebSocket client are not exposed. An experimental callback-free blocking-client
bridge accepts application-owned transport bytes; after a failed operation,
`DrainRequired` means queued messages must be polled until `Drained` before the
worker exits. The application must close its external transport. The bridge
supports QoS 0/1 subscriptions and publishing only; incoming QoS 2 PUBLISH or
PUBREL fails closed. MQTT 5 PUBACK and UNSUBACK failures are reported rather
than treated as successful operations. The bridge has not been independently
reviewed; the application owns TLS and socket lifecycle. Separate typed codec
APIs cover all control-packet families and MQTT 5 property blocks; an
incremental frame buffer has an explicit logical byte limit. These do not
provide full MQTT validation or a total-memory budget. The parser is permissive
and may normalize malformed frames. Pull queues are bounded but not
callback-equivalent; their budgets are not total-memory limits. Enhanced
authentication is experimental and requires the application to implement and
verify its authentication method and transcripts. The underlying client does
not expose MQTT 5 UNSUBACK reason codes. These bindings have not been certified
for production, arbitrary-thread FFI entry, security or other platforms.

## Local build and consumption

From the root of a matching source checkout, build the native library with the
same Rust and UniFFI facade revision as these generated bindings:

```sh
CARGO_PROFILE_DEV_STRIP=none cargo rustc --locked -p stem-mqtt-blood-facade --lib --crate-type cdylib
```

A Blood application's `package.blood` can refer to the checkout with an
explicit FFI grant (adjust the relative path):

```blood
Package {
    name: "my_app"
    deps: [Dep { name: "stem_mqtt", source: .Path { path: "../stem-mqtt/packages/blood/stem_mqtt" }, allow_ffi: true }]
}
```

Call generated APIs via the `stem_mqtt` namespace and provide the required
`stem_mqtt.UniffiFfi`, `stem_mqtt.UniffiBloodCopy` and, for async wrappers,
`stem_mqtt.UniffiBloodAsync` services. The trusted native code and its FFI
permissions are not a sandbox. On Linux, arrange for both the linker and runtime
loader to find the built library, for example by setting `LIBRARY_PATH` and
`LD_LIBRARY_PATH` to the checkout's `target/debug` directory. A separately
staged `.Path` and pinned `.Git` consumer have been tested with the current
generated bindings, with `.Git` using a disposable local repository and no
bundled library. The strict release gate passed with Blood 0.0.29 on Linux
x86-64: it regenerated and compared the sources and ran both consumer fixtures.
This does not prove public-network fetching,
Blood Bank indexing, release packaging, or other platforms.

`package.blood` has no entry point. Its generated Blood and C files are checked
against generator output by `scripts/test_blood_consumer.nu`; use generator
0.1.1 at `4f6922aa6f6d74845334666ec45d5e20a2afb544` when regenerating. The
package is not published or indexed by this checkout alone.
