# stem_mqtt — MQTT for Blood

Rust-backed MQTT 3.1.1 and 5.0 client, broker, and packet codec. The standard socket APIs support QoS 0–2, TCP, TLS/mTLS, and broker-side WebSockets. The release gate tests these bindings and package consumers on Linux x86-64 with Blood 0.0.30.

[Consumer example](../../../tests/bindings/blood/consumer/lib_tests.blood) · [API guide](../../../crates/mqtt-blood-facade/README.md) · [Coverage and limitations](../../../docs/blood-bindings-status.md)

## Install

```sh
blood pkg add github:sorinirimies/stem-mqtt@v0.11.1 --path packages/blood/stem_mqtt --name stem_mqtt --allow-ffi
```

That is the whole installation on Linux x86-64. Blood downloads the static native
archive pinned in [`package.blood`](package.blood), verifies its SHA-256 and links
it into your program, so nothing has to be built, downloaded by hand, or put on
`LD_LIBRARY_PATH`. `blood check` and `blood test` work immediately afterwards.

Only grant FFI to native code you trust. The archive carries the Rust facade that
implements the client, broker and codec; no Blood-side callback enters Rust, and
the package declares pull-style queues instead of foreign callbacks.

### Other targets

The pinned archive covers **Linux x86-64** only. Elsewhere Blood stops at link
time with `declares no prebuilt native archive for target`; build and link the
library yourself instead:

```sh
rev=$(git rev-parse HEAD)   # the release this package came from
CARGO_PROFILE_DEV_STRIP=none cargo rustc --locked -p stem-mqtt-blood-facade --lib --crate-type cdylib
native="$(realpath "${CARGO_TARGET_DIR:-target}/debug")"
cp "$native/libmqtt_blood_facade.so" <package>/vendor/   # macOS: .dylib
```

Then add `lib_dirs: ["vendor"]` to the `linux`/`macos` `Link` block in the fetched
`package.blood` (and drop the `archives` entry). This is the development path the
project's own gate uses; it needs the loader path at runtime
(`LD_LIBRARY_PATH`, or `BLOOD_DIRECT_LD=0` plus an explicit runpath when the
toolchain's linker ignores `LD_RUN_PATH`).

### Loader notes

Blood can clear `LD_LIBRARY_PATH` when running pure tests alongside FFI tests, and a
non-GNU linker may ignore `LD_RUN_PATH`. If the loader cannot find a shared
library, set `BLOOD_DIRECT_LD=0` and give the linker an explicit runpath to a
trusted directory (see the [Linux test harness](../../../scripts/test_blood_consumer.nu)).
Do not distribute binaries with a development machine’s absolute paths.

### Shared library assets

Each release also publishes `libmqtt_blood_facade.so`, its `.sha256`,
`blood-facade-source.txt` (the exact commit it was built from) and
`blood-facade-glibc.txt` (its glibc symbol-version floor) for tooling that wants a
dynamically linked copy. The floor is a conservative record of the GLIBC symbol
versions the library needs, not a runtime-compatibility guarantee.

## Verify a published install

```sh
nu scripts/test_blood_plugin.nu --tag v0.11.1
```

This installs the published package in a fresh project with a stripped
environment, then runs the real-socket consumer suite against the downloaded
archive; a missing or mismatched asset fails here rather than for the first user.

## Local development

Point a dependency at a checkout instead. Declare both projects as members of a Blood workspace at their common ancestor:

```blood
Package {
    name: "my_app"
    deps: [Dep { name: "stem_mqtt", source: .Path { path: "../stem-mqtt/packages/blood/stem_mqtt" }, allow_ffi: true }]
}
```

A workspace path still needs a native library for its target; use the
[other-targets](#other-targets) steps, or stage a provider with
`nu scripts/stage_blood_facade.nu`, which links a shared library beside the
package.

## Try it

Save this as `lib_tests.blood` and run `blood test 'match a topic filter'`:

```blood
test "match a topic filter" {
    provide { stem_mqtt.UniffiFfi, stem_mqtt.UniffiBloodCopy, stem_mqtt.UniffiBloodAsync } {
        assert(stem_mqtt.f_codec_topic_matches("sensors/+/temp", "sensors/lab/temp")?)
    }
}
```

## Choose an API

| API | Scope |
| --- | --- |
| Async client and broker | QoS 0–2, TLS, broker WebSockets and pull queues instead of foreign callbacks. No WebSocket client. Queued enhanced authentication is experimental and requires application-level transcript verification. MQTT 5 unsubscribe reports rejection as an error. |
| `BridgeClient` custom transport | QoS 0–1 only. You own socket and TLS verification. On `DrainRequired`, close the transport and poll until `Drained`. Do not retry an uncertain write blindly. |
| `ExperimentalQos2Session` | Separate narrow QoS 2 session driver for a Blood-owned transport, including in-memory reconnect. The caller must fence, close and join all old I/O before acknowledging retirement; this is not enforced by Rust. No subscriptions, QoS 0/1, keepalive, authentication, retain or MQTT 5 message properties. [Driver contract](../../../crates/mqtt-blood-facade/README.md#experimental-foreign-owned-qos-2-session). |
| `DurableQos2Session` / `DurableQos2Export` | Separate **opt-in experimental** Linux durable subset and read-only recovery export. Caller-attested storage remediation and foreign-I/O close/join are mandatory; the bounded journal has no compaction. Other targets return an explicit unsupported-platform error. See the [durability contract](../../../crates/mqtt-blood-facade/README.md#opt-in-durable-foreign-qos-2-session-experimental). |
| Packet codec | Typed control packets, properties and incremental framing. Parsing can normalize malformed input; it is not complete protocol validation. |

The async client keeps unfinished inbound QoS 2 messages in memory across a confirmed session resume. An explicit rejection preserves held messages. If CONNECT ends ambiguously with held messages, the client refuses to resume until the broker confirms a fresh session. A fresh session discards the previous session’s messages. Do not rely on this for durable application delivery.

Queue and frame limits are not total-memory bounds. Do not assume arbitrary-thread FFI entry is safe.

### MQTT 5 session persistence

MQTT 5 defaults Session Expiry Interval to zero: `clean_start = false` alone
requests an existing session but does not keep it after disconnect. Before the
first CONNECT attempt, call `f_Client_set_session_expiry_interval(client,
.Some(seconds))` to send an explicit interval. `.None` omits the property,
`.Some(0u32)` expires on disconnect, and `.Some(4294967295u32)` requests no
expiry. To resume, use a stable client ID and set `f_clean_start = false`.
The setting is frozen at the first admitted attempt and reused on reconnect;
explicit intervals are rejected for MQTT 3.1.1. The ordinary blocking client
has additive expiry constructors, and Blood custom transports can use
`f_BridgeClient_with_session_expiry(options, seconds)` with MQTT 5 options.
Broker policy may shorten expiry; the client does not persist in-flight state
across process restarts or support replay of uncertain outbound MQTT 5 work.
