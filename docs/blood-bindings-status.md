# Blood bindings: feasibility and parity status

This is an inventory and limitations record for the Blood bindings, not a parity
claim. The client and broker components do not generate directly with
`uniffi-bindgen-blood`; a separate callback-free Rust facade does, and its
source package is published from this repository's release tags.

Linux x86-64 consumers will install it as a normal dependency: `package.blood`
pins a static native archive that Blood downloads, verifies and links, so no
shared library, `LD_LIBRARY_PATH` or compiler flags are needed. That flip is
the second stage of a two-stage rollout — the archive release does not exist yet,
so today the manifest still links a locally built library. Other targets keep
building locally. Application-owned transports, queued enhanced authentication
and the durable QoS 2 sessions remain opt-in and experimental — see the tables
below before relying on them.

## Reproduction

On Linux x86-64, locally built `uniffi-bindgen-blood` executables reporting
`0.1.0-alpha.1` and `0.1.1`, and Blood 0.0.25, were available. Both generator
binaries produced the failures below. A fresh build of generator commit
`4f6922aa6f6d74845334666ec45d5e20a2afb544` also produced both failures.
The generator's README reports its full linked suite
verified with Blood 0.0.23 on Linux x86-64. The workspace uses UniFFI 0.33,
which matches the generator's UniFFI series. Debug libraries were built with:

```sh
CARGO_PROFILE_DEV_STRIP=none cargo rustc -p stem-mqtt-client --lib --crate-type cdylib
CARGO_PROFILE_DEV_STRIP=none cargo rustc -p stem-mqtt-broker --lib --crate-type cdylib
```

Generating each component with the local generator and `--crate mqtt_client`
or `--crate mqtt_broker`, respectively, failed before emitting files:

- Client: `remote, trait and callback objects are not supported: MqttAuthHandler`.
- Broker: `remote, trait and callback objects are not supported: MqttAuthProvider`.

The first diagnostic is not necessarily the only incompatible construct.
The original components remain ungenerated; this result does not apply to the
separate facade tested below. Re-run against an exact, pinned generator release
or commit before relying on it in CI.

## Inventory

The generation status in this table refers to the original client and broker
components. The separate, deliberately incomplete facade covers subsets as
listed under [Experimental callback-free facade](#experimental-callback-free-facade).

| Surface | Rust / UniFFI evidence | Blood status |
| --- | --- | --- |
| Client lifecycle, connect, publish, subscribe, unsubscribe, disconnect | `MqttClient` exported methods in `crates/mqtt-client/src/client/mod.rs`; uses async methods, records, errors and `QoS` | Generation blocked; not tested. Generator documents blocking wrappers, so scheduling, cancellation and threading must be assessed, not assumed equivalent to Rust async. |
| Client options and results, wills, TLS, reconnect, MQTT 3.1.1 / 5.0 | UniFFI records and enums in `crates/mqtt-client/src/client/types.rs` and `lib.rs` | Generation blocked; nested records, optional values and remote enum/error behavior must be tested with actual metadata. |
| Client message and disconnect notifications; enhanced authentication | `MqttMessageListener` and `MqttAuthHandler` foreign traits | Generator explicitly rejects callback-capable traits. Message polling exists but is not a replacement for enhanced authentication or callback semantics. |
| Broker lifecycle and listeners, TCP / WebSocket / TLS config, limits and events | `MqttBroker` and exported configuration / event types in `crates/mqtt-broker/src` | Generation blocked; not tested. |
| Broker authentication, topic authorization, message observation, enhanced auth and event callbacks | Five exported foreign traits in `crates/mqtt-broker/src/config.rs` | Generator rejects callback-capable traits. Auth and event queues cover only subsets and have different timing and overflow semantics. |
| Protocol codec, packet / property / topic / varint types and functions | `stem-mqtt-proto` exports public modules and is re-exported by `mqtt_client::protocol` | Not exposed wholesale through the existing client/broker UniFFI components. Requires additional interface design and a public API inventory, not merely a generator change. |
| Blocking client and user-provided transport | `stem-mqtt-client-blocking`: `Client`, `Transport`, options, polling and optional rustls | Adapted separately by the experimental callback-free `BridgeClient` and narrow `ExperimentalQos2Session` and opt-in `DurableQos2Session`; none exports the generic Rust transport trait. The foreign caller owns I/O and its retirement contract. |
| Rust convenience functions, defaults, constants, and public support modules | For example `ConnectOptions::new`, `MqttBrokerConfig::new`, codec helpers and public modules | A UniFFI record does not automatically expose all Rust inherent methods or constants. Compare every public item before claiming API parity. |
| Internal broker benchmark helpers | `bench-internals` feature deliberately exposes hidden internals | Decide explicitly whether benchmark-only APIs belong in the supported foreign public contract; do not silently count them as covered. |

The generator's `fixtures/callback-entry/README.md` documents two further
blocking safety issues. Its same-thread-only probe deliberately rejects
worker-thread entry, whereas MQTT invokes callbacks on Tokio workers. It also
reproduces UniFFI 0.33's process-global callback-vtable replacement: another
binding can overwrite a vtable while foreign handles remain live, redirecting
callback, clone and free. The probe describes no enforceable exclusive-vtable
claim and notes that a Blood trap may poison registration and leave handles
outstanding. On Linux x86-64, we independently built the fixture with
`cargo build --offline --locked`, compiled `vtable_takeover.c` with Clang,
and ran it against its real UniFFI library. It reported that replacing the
vtable reroutes an existing foreign handle. The separate
`interrupted_entry.c` native simulation also exited successfully; it is not a
Blood trap test. Do not remove the generator's rejection without resolving
and exercising these cases.

One possible design is a producer-owned Rust facade that registers Rust
callbacks and hands requests and events to Blood via bounded queues instead of
registering foreign UniFFI vtables. It must still account for concurrent
decision handling, deadlines, fail-closed authorization, shutdown, lost
notifications and callback semantics. The existing pull queues do not cover
every callback. This is a design option, not an implemented or verified
replacement.

The generator documents a 1,000,000-byte limit for recursive value graphs and
some native-bridge paths, and an initial unbounded copy of returned buffers.
Those limits cannot be generalized to all generated signatures: the probe below
successfully round-trips a nonrecursive 1 MiB message. The MQTT APIs accept
message and TLS byte vectors, while broker packet limits are configurable; a
fixed lower foreign limit on an MQTT path would prevent parity. Its documented unseeded Blood `Map` decoder is not
HashDoS-safe. Do not treat compilation alone as evidence that these limits are
appropriate for untrusted MQTT traffic.

## Experimental callback-free facade

`crates/mqtt-blood-facade` is an unpublished Rust UniFFI facade wrapping the
existing client and broker, without passing foreign callback traits across the
boundary. It exposes TCP connect, subscribe, publish, message queue polling,
unsubscribe and disconnect, broker start/stop and the existing broker pull-auth
queue. Explicit options include client TLS, credentials, last will, reconnect
and limits, plus broker TLS/mTLS, WebSocket listeners and limits. A static
exact-match allow-list ACL, bounded dynamic topic-decision queue, and independent
bounded event and message-observer queues are available. Experimental queued
enhanced authentication is also present, but awaits independent security and
concurrency review. Direct foreign callbacks and the generic Rust transport
trait remain unexposed. An experimental callback-free blocking-client byte
bridge, typed packet/property codec, incremental frame buffer and topic helpers
are available; see the facade README for limits and outstanding review.
The client has no WebSocket transport. Broker `tls_only` does not disable a
separately enabled, cleartext WebSocket listener. Foreign async wrappers block
the calling thread; auth consumers must run concurrently with connecting clients.

The Blood package gate passed on Linux x86-64 with Blood 0.0.30
(`#b47e811c`, store vintage `#0a10e4f8`) and the generator commit below:
37 compiled and linked Blood facade tests and both local `.Path` and pinned
`.Git` consumer tests (four each) passed, along with generated-source comparison,
`blood check` and `blood lint`. Lint emitted advice for generated code. The
`.Git` test used a disposable local repository, not a public fetch or actual
Blood Bank indexing.

The strict release gate previously passed on Linux x86-64 with Blood 0.0.29
(`#60aab0c7`, store vintage `#0a10e4f8`) and the generator commit below:
28 compiled and linked Blood facade tests and both local `.Path` and pinned
`.Git` consumer tests (two each) passed, along with `blood check` and
`blood lint`. Lint emitted advice for generated code. The `.Git` test used a
disposable local repository, not a public fetch or actual Blood Bank indexing.
The separate callback-free boundary fixture also passed on 0.0.29: two Rust
and four compiled, linked Blood tests, plus `blood check` and `blood lint`.
The fixture does not test networking or callback safety.

In earlier runs on Linux x86-64 using Blood 0.0.25, 0.0.26 and 0.0.28 and
generator commit `4f6922aa6f6d74845334666ec45d5e20a2afb544`, this command
passed two Rust unit tests, six codec tests, sixteen Rust socket tests and fifteen compiled/linked
Blood tests, followed by
`blood check` and `blood lint` (with generated-code advice):

```sh
nu scripts/test_blood_facade.nu /absolute/path/to/uniffi-bindgen-blood
```

The Rust tests exercised MQTT publish/subscribe, queued auth allow/deny with
credentials, last will, trusted and untrusted TLS, mTLS client certificates,
and a real MQTT-over-WebSocket handshake. The Blood tests exercised MQTT 5
QoS 0/1/2 publish/receive, MQTT 3.1.1 anonymous denial, verified TLS
publish/receive, untrusted-server rejection, WebSocket listener binding,
static ACL allow/deny, event/observation delivery and overflow, dynamic QoS 0
topic-decision allow/deny/timeout, invalid QoS/TLS errors, MQTT 5 codec
properties, and a Blood-encoded PUBLISH sent to the broker over a raw MQTT
socket plus a broker-to-Blood PUBLISH decoded from that socket, and a 1 MiB
PUBLISH round trip through the codec FFI. A Rust-owned
single-flight operation handle allows one Blood thread to drive queued
authentication, Will admission, SUBSCRIBE and QoS 1/2 topic decisions; the
Blood test exercises allow/deny and credentials. Additional Blood tests cover
mTLS including missing-client-certificate denial, reconnect and subscription
replay after broker restart, and MQTT packet exchange through the broker's
WebSocket listener using a test-only raw-socket fixture. This does not add a
WebSocket transport to the client. The runner generates disposable loopback
certificates and keys with OpenSSL. These tests do not
establish parity, security, or other platform support. No artifact has been published or indexed.

## Dynamic topic-authorization status and limits

The broker now implements a bounded queued topic-decision mode and the
experimental facade exposes it. It is separate from the existing synchronous
authorizer: configuration must happen before start with no synchronous
provider, and installing a synchronous ACL cancels pending queued decisions and
changes modes. Request IDs are not reused, all outstanding requests count
against capacity and logical retained-packet-byte budgets, and overflow,
deadline, cancellation and shutdown deny. Configured topic-decision timeouts
must be 1–30,000 milliseconds. Per-packet queued SUBSCRIBE is limited to 256
filters and 64 KiB combined filter text, and has one overall deadline.

A core refactor atomically checks lifecycle epoch and connection ID with packet
state commits, including PUBREL and retained replay; replies use the original
connection's outbound channel. Sync authorization, event and observer callbacks
run outside the gate. Rust socket tests cover queued QoS 0/1/2, subscribe,
Will, shared filters, overflow, deadlines, mode replacement and takeover with
an outstanding pulled multifilter decision. They also cover stale PUBREL and
DISCONNECT, synchronous callback takeover, and reentrant stop. This is not a
formal lock-order or security proof. Policy waits poll for peer EOF and retain
at most 4097 additional pipelined bytes before applying backpressure; EOF
behind unread data can remain unseen until the policy decision or timeout.
Read/EOF priority is limited to 16 reads before a decision-first poll, so a
ready decision may win over EOF and peer close does not guarantee cancellation.
The 30-second maximum bounds the configured wait, not runtime scheduling or
cleanup latency.
Accounting covers twice the wire-packet size, decoded property/filter vector
slots, existing read-buffer capacity and reserved read-ahead (including
TLS/WebSocket) but is not a total-memory bound: for example, additional
read-buffer spare-capacity growth and pre-admission parsing are excluded. Stop
invalidates new packet commits and Will
admission but does not join callbacks or fan-out already admitted: a Will
admitted before stop can be delivered after restart, as a barrier-controlled
test demonstrates.

The Blood runtime tests exercise dynamic QoS 0 allow/deny/timeout and, via
Rust-owned single-flight operations, queued authentication, Will admission,
SUBSCRIBE and QoS 1/2 PUBLISH. The latter does not require concurrent foreign
calls: start submits a Rust task and returns a handle, while the same Blood
thread services requests and then reads the result. Dropping the handle does
not cancel the task. This avoids—but does not solve—the Blood `fork` restriction:
the generator's `UniffiFfi` service remains non-shareable, and concurrent
foreign calls have not been certified. Direct operations do not share the
single-flight slot and must be coordinated separately.

The authentication queue has been hardened to count all outstanding requests
against the configured capacity (clamped to 4096) and a fixed 64 MiB logical
retained-CONNECT and credential budget. It denies new overflow, times out after
10 seconds, reaps cancelled requests, fences lifecycle and auth-mode changes,
and monitors peer EOF with the same bounded backpressure tradeoff. This logical
budget is not a total-memory bound. A focused independent re-review found no
new concrete defects in scope, but did not run tests or prove concurrency/FFI
safety; the passing Blood tests are functional evidence only.

An experimental local provider can be staged with
`nu scripts/stage_blood_facade.nu GENERATOR NEW_OUTPUT_DIRECTORY` and tested as
an independent `.Path` dependency with `nu scripts/test_blood_consumer.nu GENERATOR`.
The latter checks explicit `allow_ffi`, linking, loading and loopback MQTT on
Linux x86-64 Blood 0.0.25 and 0.0.28. It sets `LIBRARY_PATH` and
`LD_LIBRARY_PATH` to the staged native library. A pinned `.Git` consumer
also passes for the current generated snapshot against a disposable local-only
repository with the same package subdirectory and no bundled native library.
It does not test public-network fetching, other platforms, discovery or publication. A source package is now
present at `packages/blood/stem_mqtt`, but no release has been made.

## Experimental queued enhanced authentication — review gate

The presence-aware broker provider and per-attempt client exchange factory are
callback APIs, not a safe Blood bridge. The client handshake now releases its
connection-state mutex across I/O and callback decisions, with generation-fenced
activation. Focused independent reviews found and prompted fixes for admission
and cancellation/teardown races; the latest focused re-review found no new
concrete defects in the last-shared-state teardown and task-slot assumptions.
It is not a concurrency proof, and a synchronous foreign callback cannot be
preempted. The Blood generator's
callback vtables and worker-thread entry remain unverified. Do not adapt these
synchronous hooks by blocking for a Blood response.

Native async decisions now cover client initial and challenge data, server-final
verification and broker rounds. They preserve absent versus present-empty data;
queue decisions and attempts use non-reused IDs and deny on failure, timeout,
cancellation or mode/lifecycle invalidation. Attempt reservations remain held
across rounds, and on the broker through Will admission and session attachment;
decision reservations remain until futures are reaped. The implementation uses
short state gates rather than holding a core mutex across a foreign decision and
requires no foreign callback. A real-socket test with Blood 0.0.25, 0.0.26
and 0.0.28 serviced both endpoints on one thread through a Rust-owned operation
handle; Rust tests cover
presence, cancellation, replacement, reconnect, between-round capacity and
Will-admission retention. See the facade README for exact limits, frame caps,
accounting exclusions and EOF behavior. These are functional results, not a
concurrency, FFI or security proof. Independent review is outstanding; do not
use this experimental path in production or publish it as security-certified.

## Callback-free boundary probe

`tests/bindings/blood/fixture` is a private, isolated Rust test producer, not
an MQTT client or broker. Its local message record is converted through the
actual `MqttMessage` and Rust topic validator. It tests a possible ABI shape
without registering a UniFFI callback trait. Run it with an explicitly supplied
generator executable:

```sh
nu scripts/test_blood_boundary.nu /absolute/path/to/uniffi-bindgen-blood
```

On Linux x86-64, Rust 1.101.0, Blood 0.0.25 and 0.0.28, and generator 0.1.1 freshly
built from commit `4f6922aa6f6d74845334666ec45d5e20a2afb544`, the runner
passed two Rust unit tests and four linked Blood tests, `blood check` and
`blood lint` (lint emitted advice about generated code). The Blood tests
cover QoS values 0–2, a Unicode topic, empty and binary payloads, distinct
invalid-topic and invalid-QoS declared errors, and a 1,048,576-byte nonrecursive
payload. A generated blocking wrapper also calls an immediately-ready Rust
async function and checks its declared error; this does not test worker wakeups
or cancellation. The runner stages generated files and the library in a temporary
package and removes it afterwards. It does not exercise networking, callbacks,
concurrency, shutdown, broker APIs, TLS, generic transport, or any other
platform. Do not treat this fixture as a security review or performance
benchmark.

## Implementation and release gates

1. Enumerate public Rust client, broker, codec and blocking-client items and
   relevant feature configurations against the precise intended foreign API;
   record any semantic differences rather than equating UniFFI exposure with
   the Rust surface. Add missing exports via a versioned, reviewed API, without
   breaking existing language bindings.
2. In the generator, support the actual metadata shapes, particularly foreign
   callbacks (including record/optional results and errors), remote types,
   async object methods and owned/nested values. Specify callback ownership,
   retain/release, foreign-thread entry, reentrancy, shutdown and cancellation.
   Deny authorization/authentication on failure; never silently permit it.
   Ensure a blocking wrapper cannot deadlock waiting for its own callback.
   Test lifetime/race/failure cases with real compiled Blood code and real
   UniFFI scaffolding, not generated-source snapshots alone. Pin a generator
   version only after these tests pass.
3. Test real client and broker together from Blood: both protocol versions,
   QoS 0/1/2, subscriptions, retain/will, reconnect, session persistence,
   every callback including authorization denial and multi-round authentication,
   queue overflow/timeouts, errors, start/stop and in-flight cleanup. Exercise
   TLS, mutual TLS and WebSocket where supported, large binary messages at and
   beyond limits, and malformed inputs. Cover the additional codec and blocking
   surfaces if parity with those crates is claimed. Test supported platforms
   independently; the existing generator's Linux results do not establish
   compatibility on Windows, macOS or other architectures.
4. Measure release binary size, allocations, copy volume and throughput with
   reproducible baselines before making optimization claims. Preserve ownership,
   backpressure, limits and error behavior when optimizing.
5. Integrate a reproducible library package with a leading `///` description,
   CI, documentation and examples. Blood Bank discovery reportedly requires a
   public repository with the `blood-lang` topic and a library `package.blood`
   outside tests, examples and vendor directories; validate the package using
   the indexer's Linux x86-64 Blood 0.0.28 check before claiming it is indexed.
   Run package consumption tests and project gates, then publish only verified
   artifacts and independently verify release and index availability.

## Itemized facade coverage and gaps

This is a source inventory as of the experimental facade, not a parity claim.
Tests and unsupported targets are specified above; an exposed option is not a
claim that every combination has been tested from Blood.

| Rust surface | Facade / Blood status and semantic differences |
| --- | --- |
| `MqttClient::new`, `ConnectOptions::{host,port,client_id,version,clean_start,keep_alive_secs,username,password,will,connect_timeout_secs,operation_timeout_secs,auto_reconnect,reconnect_backoff_secs,reconnect_max_backoff_secs,tls,max_packet_size}` | Exposed as simple constructor or `client_options`/`with_options`; version is a Boolean. Blood exercises one reconnect and subscription replay after broker restart, not every reconnect/session mode. |
| `ConnectOptions::{auth_method,auth_data}`, `MqttAuthExchangeFactory`, `MqttAuthExchange`, `MqttAuthHandler`, `MqttAuthVerifier`, `MqttEnhancedAuthProviderV2` | Direct callbacks are **not exposed**. Experimental callback-free queues cover client initial/challenge/final verification and broker rounds with different semantics; callers implement the method and transcript verification. Independent security/concurrency review is outstanding. |
| `MqttClient::{connect,is_connected,publish,subscribe,unsubscribe,disconnect}` | Exposed; async wrappers block the Blood caller. The single-flight start/poll adapter covers connect/subscribe/publish/unsubscribe, not disconnect. MQTT 5 unsubscribe accepts only a single 0x00 or 0x11 reason. Rejected or malformed acknowledgements preserve the replay entry. |
| `MqttClient::{enable_message_queue,next_message,last_disconnect_reason}` | Exposed; queue changes follow core semantics. `MqttMessageListener` is **not exposed**; polling is not callback-equivalent. |
| `MqttMessage`, `ConnectResult`, `SubscribeResult`, `MqttError` | Message and connection result fields exposed; subscription returns the reason code directly. Facade errors retain display text but not all Rust error variants. |
| `MqttBrokerConfig` and `BrokerTlsConfig` fields | Exposed via `broker_options`/`with_options`, including cleartext WebSocket and mTLS settings. Blood tests exercise mTLS and broker WebSocket packet exchange with a raw-socket fixture; the MQTT client itself does not support WebSockets. `tls_only` does not disable WebSocket. |
| `MqttBroker::{start,stop,is_running,client_count,bound_port,bound_ws_port,bound_tls_port}` | Exposed. Stop fences new commits, not callbacks or deliveries already admitted. |
| `MqttBroker::{set_auth_provider,enable_auth_queue,next_auth_request,resolve_auth_request}` | Foreign provider callbacks **not exposed**. Pull auth exposed with count/byte limits and deadlines; current changes have not received a full security or lock-order proof. |
| `MqttBroker::set_authorizer`, authorizer callbacks | Direct callback **not exposed**. Exact-match static ACL and bounded queued decisions are alternatives with different timing, filter and Will semantics. |
| `MqttBroker::{set_message_observer,set_event_listener,enable_event_queue,next_event}` | Direct callbacks **not exposed**. Bounded separate event/observation queues use drop-new behavior and counters; they are not lossless callback equivalents. |
| `MqttBroker::set_enhanced_auth_provider`, `EnhancedAuth*` | Direct provider callbacks are **not exposed**. An experimental bounded async broker-round queue is exposed, with lifecycle/mode fencing, attempt IDs, logical reservation limits and the differences described above. Independent review is outstanding. |
| `mqtt-proto::{ack,connect,error,packet,properties,publish,subscribe,support,topic,varint}`, QoS/version helpers | **Partial:** first-frame/type decoding for all packet kinds, typed encode/decode across all 15 control-packet families through separate PUBLISH, control and session APIs, ordered typed MQTT 5 property block encode/decode for all 27 `mqtt-proto` properties, and topic validation/matching. `CodecStream` adds bounded incremental first-frame buffering with caller-provided version, explicit error recovery and a 16 MiB maximum logical unconsumed-byte cap; this is not complete Rust codec API parity or a transport. Buffer capacity, FFI and parser copies, returned values and number of streams are outside that cap. The core decoder can accept zero packet IDs, reserved CONNECT flags and extraneous body bytes; re-encoding may discard or normalize such bytes. Unknown MQTT 3.1.1 CONNACK return codes are mapped to a generic value and may not re-encode. Property placement, multiplicity and authentication semantics are not validated; property conversion has no facade-level memory budget. The parser is not a full MQTT semantic/security validator; the frame limit is not a total-memory bound. |
| `stem-mqtt-client-blocking::{Transport,Options,Client,Message,Stats,Error}`, TLS transport | **Experimental partial adaptation:** callback-free `BridgeClient` uses a dedicated bounded Rust worker and byte FIFOs atop opt-in logical frame/inbox limits. Its QoS 2 guard remains: publish/subscription are unavailable and inbound QoS 2 fails closed. Separately, `ExperimentalQos2Session` provides a narrow in-memory QoS 2 foreign-I/O driver with reconnect and explicit caller-asserted close-and-join retirement; it does not support subscriptions, QoS 0/1, keepalive, credentials, Will, retain or MQTT 5 message properties. The application owns transport and TLS; neither API establishes total-memory bounds or full parity. Independent integration review remains outstanding. A separate opt-in Linux-only `DurableQos2Session` with explicit acknowledgements and read-only `DurableQos2Export` is also experimental, bounded and append-only; unsupported platforms return an explicit error. Caller-attested storage remediation and old-I/O close/join are required; independent review remains outstanding. See the [durable contract](../crates/mqtt-blood-facade/README.md#opt-in-durable-foreign-qos-2-session-experimental), [in-memory driver contract](../crates/mqtt-blood-facade/README.md#experimental-foreign-owned-qos-2-session) and [blocking bridge design](blood-blocking-transport-design.md). |
| Rust convenience/default functions, builder methods, support modules, benchmark-only `bench-internals` | Only documented facade constructors/default helpers and wrappers are exposed; the remainder is not covered. |
| Platforms, WebSocket client, FFI callbacks, cancellation and threading | Only Linux x86-64 Blood 0.0.25/0.0.26/0.0.28/0.0.29/0.0.30 has the listed facade tests, including typed property, control-family, session-family, incremental-stream and callback-free bridge additions. The Rust client itself has no WebSocket transport; foreign callbacks and safe arbitrary-thread FFI entry remain unsupported. Operation-handle drop does not cancel MQTT work. |

`packages/blood/stem_mqtt` contains a library manifest with a leading
experimental description, no entry, and generated sources; its native Rust
library must be built and made available separately. Local Blood 0.0.28
`check` and the separate consumer test pass. The repository owner reports that
the `blood-lang` GitHub topic has been added; it was not independently checked
in this offline run. Public repository discovery, indexing and public-network
`.Git` consumption remain unverified.

### Strict generated-binding and consumer gate

On Linux x86-64, set `BLOOD_BINDGEN_SOURCE` to a **clean Git checkout** at
`4f6922aa6f6d74845334666ec45d5e20a2afb544`, put Blood 0.0.30 on `PATH`, and
run `just check-blood`. The gate builds the pinned generator with `--locked`,
executes the real facade tests, regenerates the source package, compares all
three generated files byte-for-byte, and runs both `.Path` and disposable local
`.Git` consumers. Missing tools, an incorrect/dirty generator checkout, a
wrong Blood version, drift, and consumer failures are errors, never skips.
`just check-release` requires this gate; `just check-all` remains the general
Rust/Nushell gate and does not run it. CI invokes the reusable Blood gate for
pull requests; GitHub and Gitea release workflows capture the checked-out
source commit, validate that commit's workspace version, and run their Blood
gates and later release jobs at that same immutable SHA; tag-push runs use the
event SHA rather than resolving the tag again. Immediately before publishing
release assets, tag-push and tag-only manual runs recheck that the remote tag
peels to the validated commit. That network check and publication are **not
atomic**: release tags must also be protected against movement or deletion on
each host. Only manual runs with an explicit source override intentionally skip
this equality check. `push-release-all` requires a clean tree, runs
`check-release`, rechecks the tree and branch/commit, and pushes the captured
commit plus only explicitly selected annotated tags that peel to it. It reports
failure if no release remote is configured or any configured remote fails. The GitHub
repository's branch protection must separately require the CI check.
CI verifies the downloaded Blood 0.0.30 archive against its pinned SHA-256
before extraction or execution; local `check-blood` uses the caller's installed
compiler and does not download tools.
Passing does not establish safety, actual Blood Bank indexing or public fetching.

### Publication and native distribution

The source package is published from this repository (`packages/blood/stem_mqtt`,
`blood pkg add github:sorinirimies/stem-mqtt@<tag> --path packages/blood/stem_mqtt --allow-ffi`).
The current manifest pins the published [`blood-native-v1` archive](https://github.com/sorinirimies/stem-mqtt/releases/tag/blood-native-v1). Blood downloads, verifies, and statically links it on glibc Linux x86-64. This native asset URL is independent of the source package tag, so the asset can be verified before the manifest references it. The `v0.11.0` source tag retains its original shared-library installation.

- **Facade additions need a new native archive.** The manifest pins an
  already-published archive (`blood-native-v1`) that cannot gain symbols, so a
  facade method added after that archive was built makes the checked-in
  generated bindings reference a symbol the pinned archive lacks. The generated
  package is still regenerated and committed so the drift check stays honest,
  and the strict Blood gate, the `.Path`/local `.Git` consumers and the real
  Blood tests all link the **locally built** library. `check-blood-archive`
  therefore fails, by design, until the archive is rebuilt and re-pinned:
  publish a new immutable tag (`scripts/ci/blood_native_archive.nu --release`
  in the pinned image) and point the manifest at it with
  `--update --url <new URL>`. A release cannot skip this, because
  `verify_release_publish.nu` reads the manifest at the tag and refuses an
  archive whose digest disagrees with the pin. Clients that installed from
  `blood-native-v1` keep working with the API that archive was built for; the
  counter appears for them in the release that ships the refreshed archive.
- **Pin, and write-once URLs.** The manifest records the archive URL and its SHA-256; Blood
  verifies the digest, so a replaced or truncated asset fails the link instead of running unexpected
  code. `just check-release` rebuilds and compares (`blood_native_archive.nu --check`). A URL that
  consumers pin may never change bytes, so `--update` refuses to swap the digest under an unchanged
  URL and requires `--update --url <new URL>` whose content already matches the build; while no
  archive is pinned (stage 1) a version bump is a no-op instead of failing. On the server side the
  release job reads the manifest **at the tag** and refuses to replace an asset whose digest
  differs, so a manual source override cannot publish bytes the tag does not pin.
- **Build identity is the container, not just rustc.** Identical sources produced different
  archives under the host's GNU ar 2.47 and the pinned image's ar 2.40, so the builder runs in
  `rust:1.90.0-bookworm` pinned by digest (rustc, ar, tar and gzip together). Two container builds
  of the same tree, mounted at different paths, produced the same digest — that is the
  reproducibility evidence, and it is limited to this image on Linux x86-64.
- **Static, not shared.** Blood refuses `$ORIGIN` runpaths on Linux and does not put a fetched
  archive's `lib/` on the loader path, so a shared object would need manual loader setup. Linking a
  static archive removes that step; the resulting program has no `libmqtt_blood_facade` dependency
  at all.
- **Scope.** Linux x86-64 only. Other targets fail at link time with Blood's `declares no prebuilt
  native archive for target` and need the documented local build. macOS, Windows and musl consumers
  are unverified. The archive is ~25 MiB uncompressed (a static Rust library), carried in every
  consumer binary that uses MQTT.
- **Verification without publishing.** `nu scripts/ci/blood_plugin_smoke.nu` mints a throwaway CA,
  serves the built archive over local HTTPS and points a throwaway Git mirror at it, then installs
  it with `LD_LIBRARY_PATH`, `LIBRARY_PATH`, `LD_RUN_PATH`, `BLOOD_DIRECT_LD` and `BLOOD_CC` unset
  and runs the five real-socket consumer cases. The `blood-package` CI job runs it on every pull
  request, so the mechanism is proven before the release URL exists.
  `nu scripts/test_blood_plugin.nu --tag <tag>` is the same check against a published tag.
- **No indexer claim.** Blood Bank's published index had not listed
  `sorinirimies/stem-mqtt/packages/blood/stem_mqtt` as of the 2027-01-02 crawl; its logs show the
  crawler's discovery budget, not a package rejection.

The facade crate is `publish = false`; a Blood source package is not a crates.io release, and
`blood check` verifies types rather than linking or behavior.

Before any scoped public announcement, review the entire candidate diff and
its security/lifecycle changes, commit a coherent revision, run the checks on
that exact revision, verify public fetch and indexer behavior, and provide
reproducible matching-native-library instructions and explicit FFI trust,
platform, queue, unsupported-feature and instability notices. If the indexer
exposes the package as generally discoverable, its description and landing page
must retain that scope. A production or parity claim additionally requires the
broader gates above. Publishing, tagging, indexing and native artifact release
have not occurred in this checkout.

### Narrow performance observation

`scripts/bench_blood_facade.nu GENERATOR` runs a release-built, single-client,
32-byte loopback publish/receive baseline (20 warm-ups and 200 measured
roundtrips per QoS). Four Blood 0.0.28 / Rust 1.101.0 runs on a Ryzen 7 5800X
reported 21.3–21.9 µs QoS 0, 34.4–35.8 µs QoS 1, and 61.7–78.2 µs QoS 2 per
round trip. They include FFI, Tokio, broker, and TCP, and are not compared to a
Rust or other-language baseline. See the facade README for exact values and
limitations; no optimization claim is made.
