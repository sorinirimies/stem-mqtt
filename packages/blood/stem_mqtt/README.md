# stem_mqtt — experimental Blood bindings

MQTT 3.1.1 and 5.0 client, broker and codec backed by Rust. Tested on Linux x86-64 with Blood 0.0.29 and 0.0.30. The source package does not bundle the shared library.

[Consumer example](../../../tests/bindings/blood/consumer/lib_tests.blood) · [API guide](../../../crates/mqtt-blood-facade/README.md) · [Coverage and limitations](../../../docs/blood-bindings-status.md)

## Linux x86-64 release library

GitHub Releases provide `libmqtt_blood_facade.so` and
`libmqtt_blood_facade.so.sha256` for Linux x86-64, plus
`blood-facade-source.txt`, the full commit used to build the library, and
`blood-facade-glibc.txt`, its glibc symbol-version requirement. Obtain all
four from the **same release**; verify the checksum and use that exact commit
for the Blood package source:

```sh
sha256sum --check libmqtt_blood_facade.so.sha256
cat blood-facade-glibc.txt
getconf GNU_LIBC_VERSION  # Must be at least the recorded GLIBC_minimum.
rev=$(cat blood-facade-source.txt)
native=$(pwd -P)
export LIBRARY_PATH="$native${LIBRARY_PATH:+:$LIBRARY_PATH}"
export LD_LIBRARY_PATH="$native${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LD_RUN_PATH="$native${LD_RUN_PATH:+:$LD_RUN_PATH}"
```

The checksum detects corruption, not a malicious replacement of both files;
obtain the assets from the trusted release. Verify that the release's source
commit is the one you intend to use, especially for manually rebuilt releases.
The release workflow runs real Blood consumers against the release-profile
library before uploading it and verifies its glibc manifest against the ELF.
The listed floor conservatively covers the GLIBC symbol versions and known ABI
requirements recorded by the library; it can change between releases and is not
a guarantee of runtime compatibility. The same-runner smoke test does not validate older distributions.
This asset is Linux x86-64 only; it is not bundled
in the Blood source package and does not change the experimental API limits.

## Build the native library

Alternatively, from the root of a matching source checkout, build the native library with the
same Rust and UniFFI facade revision as these generated bindings:

```sh
rev=$(git rev-parse HEAD)
CARGO_PROFILE_DEV_STRIP=none cargo rustc --locked -p stem-mqtt-blood-facade --lib --crate-type cdylib
native="$(realpath "${CARGO_TARGET_DIR:-target}/debug")"
export LIBRARY_PATH="$native${LIBRARY_PATH:+:$LIBRARY_PATH}"
export LD_LIBRARY_PATH="$native${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LD_RUN_PATH="$native${LD_RUN_PATH:+:$LD_RUN_PATH}"
```

Blood 0.0.29 can clear `LD_LIBRARY_PATH` when running pure tests alongside FFI tests. GNU ld can embed `LD_RUN_PATH`, but other linkers may ignore it. If the loader cannot find the library, set `BLOOD_DIRECT_LD=0` and configure an explicit linker runpath to a trusted directory (see the [Linux test harness](../../../scripts/test_blood_consumer.nu)). Do not distribute binaries with a development machine’s absolute paths.

## Install in a Blood project

In the same shell, switch to your Blood project. For a revision available on GitHub:

```sh
blood pkg add "github:sorinirimies/stem-mqtt@$rev" --path packages/blood/stem_mqtt --name stem_mqtt --allow-ffi
blood check
```

Only grant FFI to native code you trust. `blood check` verifies types, not linking. Keep the library on the loader path at runtime.

For local development, use a path dependency instead:

```blood
Package {
    name: "my_app"
    deps: [Dep { name: "stem_mqtt", source: .Path { path: "../stem-mqtt/packages/blood/stem_mqtt" }, allow_ffi: true }]
}
```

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
| Async client and broker | QoS 0–2, TLS, broker WebSockets and pull queues instead of foreign callbacks. No WebSocket client. Enhanced authentication requires application-level transcript verification. MQTT 5 unsubscribe reports rejection as an error. |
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
