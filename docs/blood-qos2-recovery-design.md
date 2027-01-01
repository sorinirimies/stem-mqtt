# QoS 2 for the callback-free blocking bridge: design gap

**Not implemented.** The current bridge rejects QoS 2 subscriptions and
publishes; an inbound QoS 2 PUBLISH or PUBREL fails closed without PUBREC or
PUBCOMP. Its independent re-review found no new concrete defects within the
reviewed scope, not a proof of safety. The legacy blocking receive path does
not deduplicate QoS 2 and is not an implementation to expose as exactly-once.

## Why a local handshake is insufficient

The bridge's worker owns a blocking `Client<QueueTransport>`. On operation or
transport failure it closes the bridge (after permitting queued-message drain)
and drops the client. A new bridge creates a different client and input/output
queues. There is no operation for replacing the transport while retaining the
old session state. The blocking client has no bounded table of in-flight QoS 2
packet identifiers, no retained outbound exchange, and no API to transfer that
state to a newly connected transport.

A successful write completion can mean bytes reached the external transport;
a failed or timed-out completion can have unknown effect. Therefore, after a
lost connection, treating a new publish as a fresh operation or reusing its
packet identifier can duplicate or lose an exchange. Conversely, remembering a
payload but not whether PUBREC or PUBCOMP was received is not sufficient to
choose the protocol continuation. Session Present, Clean Start and broker
session expiry also affect whether a retained exchange can be resumed. The
current callback-free queues do not solve those state transitions.

## Required work before enabling QoS 2

* Define one bounded session owner that survives transport replacement, with
  exclusive ownership of all in-flight packet IDs and outbound payloads. Its
  API must distinguish a continuing session from a reset, and report unknown
  prior effects rather than silently replaying into a different session.
* Define bounded inbound state for QoS 2 PUBLISH/PUBREL retransmissions and
  outbound state for PUBLISH/PUBREC/PUBREL/PUBCOMP. Record each transition at
  the correct point relative to accepted and ambiguous writes. Verify all
  MQTT 3.1.1 and MQTT 5 reason codes, packet-ID reuse and retransmission rules
  against the specifications, including duplicate and invalid packet order.
* Reserve message count and logical topic/payload bytes across both the inbox
  and every in-flight inbound message **before** acknowledging it. Bound
  retained outbound data as well. Define fail-closed behavior, already
  acknowledged-message draining, and what happens when reservations cannot
  be obtained. State overhead, parser and FFI copies, caller-owned data,
  transport buffers and allocator capacity remain outside logical budgets.
* Fence input, EOF, write requests and completions by a non-reused transport
  generation. A late completion or late inbound data from a replaced transport
  must not affect its successor. Preserve an in-flight command's outcome
  across replacement without allowing a second operation to reuse its ID.
* Specify explicit close, drop, cancellation, worker shutdown, session reset,
  broker session loss and timeout behavior. A bounded in-memory session owner
  cannot by itself promise recovery after process crash or durable application
  delivery; a persistence/acknowledgement contract would be needed for that.
* Preserve legacy blocking APIs by opting into the new policy and state; do
  not relax the existing bridge guard until its semantics are established.
  A clean-start-only mode would be a restricted subset, not persistent-session
  QoS 2 parity.

Independent review must cover protocol state, limits, lifecycle, generation
fencing and foreign I/O. Tests need deterministic wire traces at each cut
point, duplicated packets and acknowledgements, partial and ambiguous writes,
count/byte exhaustion, disconnect/reconnect with Session Present both true and
false, session reset, real MQTT 3.1.1/5 brokers, and the actual Blood FFI. None
of these tests alone establishes a crash-durability or total-memory guarantee.

## Foreign I/O retirement barrier prototype

`crates/mqtt-client-blocking/src/foreign_session_transport.rs` is a private,
unwired control-thread prototype. It couples the existing QoS 2 model's lease
lifecycle to one registered foreign read and one registered foreign write.
Each receives a non-reused operation ticket. Starting retirement fences new
operations, and a completion after fencing is explicitly marked retired and
must not be applied to session state. Retirement remains blocked until both
registered operations have completed; only an explicit caller acknowledgement
permits a new generation. Stale and duplicate tickets cannot release a newer
operation. QoS 2 frame-write authorizations are paired with the external write
ticket; failed or partial writes fence the generation and late completions do
not confirm the model. Decoded peer events have a separate count and logical
byte budget and remain in wire order while a write completion is outstanding;
the driver must explicitly retry processing after confirmation. Unprocessed
received events survive retirement, must be reconciled in order after the I/O
barrier, and block reattachment until resolved. If an event cannot be processed,
the caller can explicitly recover it, but must then discard uncertain state
before attaching again. Overflow and late retired read completions force an
explicit uncertain reset, rather than silently replaying after losing data.
Held messages can be recovered and uncertain outbound exchanges explicitly
discarded only after retirement; discarding cannot undo remote effects.
Inbound deliveries remain budgeted by the existing model, separately from the
event queue. Tests cover ambiguous outbound replay, duplicate inbound packets,
capacity denial, session loss, ticket and generation exhaustion, cross-owner
lease/ticket misuse, and stale completions. Session leases and exchange tickets
carry a process-local owner identity from a mutex-protected monotonic,
non-wrapping allocator; exhaustion or mutex poisoning fails closed. These private identities are not persistent or
transferable across processes or loaded-library instances. A scripted loopback
TCP peer exercises a foreign-owned socket's outbound reconnect, a PUBREC
arriving before write notification, and the QoS 2 handshake for both MQTT versions.

A narrow input stage accepts read-ticket-fenced bytes, caps its byte buffer at
256 KiB, and frames a restricted QoS 2 subset in order. Unsupported packet
kinds and properties are rejected; fragmented, pipelined and malformed input
are tested. Undecoded bytes at retirement force an explicit uncertain reset.
The stage encodes bounded QoS 2 frames after obtaining session write tickets;
encoding failure fences the generation. A feature-gated callback-free driver
adds CONNECT/CONNACK, pinned caller-supplied identity labels, ordered output
selection and operation correlation. `ExperimentalQos2Session` exposes this
subset through UniFFI. It is not a full client and omits subscription, QoS 0/1,
keepalive, credentials, Will, retain and MQTT 5 message properties.

This driver **does not own, close, or cancel the foreign socket** and cannot
verify the caller's acknowledgement. It does not provide complete protocol
validation, authenticate a peer or start a worker. Rust and Blood 0.0.29 tests
exercise QoS 2 resume against the real broker and Blood-owned sockets for both
protocol versions. These are scoped interoperability tests, not proof of
production readiness. Queue limits count logical content, not total allocation,
copies, or foreign-owned buffers.
A caller that acknowledges while an old foreign write can still execute
can corrupt either stream; close-and-join is an explicit caller assertion and
independent review of the driver and foreign API contract remains mandatory.
The legacy `BridgeClient` QoS 2 guard is unchanged.

## Official-source check and first stage

On this development run, the official OASIS Standard HTML sources were fetched
and inspected (the files are not vendored):

* [MQTT 5.0 OASIS Standard](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html), SHA-256 `16f24e2b021d86b3bbb2b39c8b5ee134b3d39f69320ba61d3c07a38af74e696c`.
* [MQTT 3.1.1 OASIS Standard](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html), SHA-256 `5ee3be2571a184beeab24b82aa332bf5c79e31c3d054d3af66a84bbd813895b0`.

MQTT 5 §4.3.3 [MQTT-4.3.3-1 through -12] describes the
PUBLISH/PUBREC/PUBREL/PUBCOMP states, inbound deduplication and packet-ID
reuse; §4.4 [MQTT-4.4.0-1] requires retransmission when an existing session is
resumed and prohibits retransmission at other times. This is stronger than the
MQTT 3.1.1 §4.4 [MQTT-4.4.0-1] requirement to retransmit when reconnecting with
CleanSession 0. MQTT 5 §3.5.2.1 and §3.7.2.1 specify the PUBREC and PUBCOMP
reason codes; a PUBCOMP `0x92` is not proof of delivery. Both standards' §4.6
[MQTT-4.6.0-1 and -4] require PUBLISH retransmissions in original send order
and PUBREL packets in PUBREC receipt order. MQTT 5 §3.2.2.1.1
[MQTT-3.2.2-2 through -5] covers Session Present reconciliation, and
§3.1.2.11.2 covers session expiry (absent defaults to zero). The exact
normative text and the relevant version of the standard, not this summary,
should govern implementation and review.

`crates/mqtt-client-blocking/src/qos2_session.rs` contains an **internal,
unwired stage** with bounded outbound exchanges and a bounded inbound QoS 2
model. The previous outbound replay revision was independently re-reviewed;
that review found no new concrete defects within scope, not transport or FFI
proof. PUBLISH retries follow first-write-attempt order, PUBREL follows PUBREC
receipt order, and a never-attempted PUBLISH remains DUP=0. A begun but
unconfirmed external write is ambiguous. A single authorized write is active
at a time; replay descriptors must be refreshed after ACKs and authorized
with `begin_write` immediately before external I/O.

The new inbound stage chooses MQTT 3.1.1 §4.3.3's method A: reserve an inbound
message before scheduling PUBREC, retain it until PUBREL, then move it exactly
once into a drainable queue and schedule PUBCOMP. Until PUBREL, a repeated ID
is re-acknowledged without storing or delivering another payload; PUBRECs are
scheduled in PUBLISH receipt order (both standards §4.6 [MQTT-4.6.0-3]).
Duplicate PUBRELs are answered again, without redelivery. An unknown PUBREL
receives PUBCOMP success in MQTT 3.1.1 and `0x92` in MQTT 5 (§3.7.2.1). MQTT 5
PUBREL accepts `0x00` and `0x92`, whereas MQTT 3.1.1 has no reason byte (§3.6.2.1).
The model currently moves an existing message into the delivery queue on either
valid MQTT 5 PUBREL reason. Independent inbound/expiry review found no concrete
defects within scope, but did not reach a normative conclusion on this `0x92`
interpretation. After an ambiguous PUBCOMP write and retirement, an incoming
PUBLISH reusing the ID is treated as new only if a PUBCOMP write was actually
begun. This relies on a compliant sender not resending its old PUBLISH after
PUBREL (both standards §4.3.3); the review is not wire or FFI proof.

The inbound logical count/byte reservation covers **both** held messages and
queued deliveries until the application drains them. In-flight inbound IDs
and pending ACKs have separate count limits; these each use the configured
per-direction in-flight limit. Outbound reservations are separate, so their
configured limits are additional, not a process-wide shared budget. Queue/ID
exhaustion or a malformed input fences the active lease: the caller must
retire the transport rather than skip the frame and continue. Draining already
queued deliveries remains possible while fenced or detached. On a lost session,
held messages cannot be silently discarded: the detached caller must explicitly
recover each, with a flag indicating whether PUBREC might have been sent,
before resetting. This recovery transfers ownership to the caller, can have
unknown remote effects, and is not an exactly-once delivery promise. The
session's logical budgets exclude parser allocations, pre-admission/caller/FFI
copies, transport buffers, vector capacity, state overhead, caller-held results,
other sessions and worker threads. The stage accepts only resolved topic names,
with the project's 256-level topic limit; topic alias and MQTT 5 properties must
be handled by a future integration.

The model records MQTT 5 CONNECT expiry (absent means zero), CONNACK override,
and a conservatively applied possible DISCONNECT override, and distinguishes
MQTT 3.1.1 clean from persistent sessions. A zero-expiry retirement marks an
unsettled session lost while retaining held messages for explicit recovery.
For finite nonzero expiry a **cooperative local abandonment clock** starts at
the first active lease retirement; failed connection attempts and delayed
retirement completion do not restart it. At or after the interval the model
marks the session lost, rejects resume, and retains accepted work for explicit
recovery. Reconnect admission and CONNACK application check the deadline; a
caller can also advance it while detached. A successful resume clears the old
clock and a later retirement starts a new one. `0xFFFFFFFF` (and MQTT 3.1.1
persistent sessions) have no finite deadline. Even before the local deadline,
replay still requires the broker to report Session Present; false reports loss.

This clock is **not the broker expiry clock**: the remote network connection
could have closed before local retirement begins. Conversely a failed or
ambiguous DISCONNECT can leave the broker retaining a session when the local
policy has abandoned it. It is not a wall-clock memory-retention guarantee:
there is no background timer, held messages stay allocated until recovered or
explicitly reset, and platform monotonic-clock behavior across suspend varies.
A possible DISCONNECT expiry extension is not assumed to have taken effect
after an ambiguous write; a shortening is applied conservatively and may
require reset even if not received. Integration must arrange timely clock
advancement, actual connection retirement, Session Present reconciliation, and
independent review; local expiry does not establish protocol conformance. The
clock and initial socket harness were independently reviewed with no concrete
defects within scope, not as proof of the broker clock or real integration.

The new private `tcp_session_transport.rs` increment couples the model to an
**exclusively owned plain TCP stream**. It fences new operations on retirement,
shuts down the old socket, and refuses its nonblocking retirement barrier until
all registered read/write syscalls return. It permits at most one read and one
write at a time; each generation has a non-reused identity and stale handles
cannot access the replacement. EOF and non-transient I/O errors fence new
operations; a write failure or retired in-flight write has unknown external
effects. The controller must then retire explicitly. Socket shutdown can fail
or fail to wake an operation: a failed shutdown leaves the generation retiring,
and the barrier remains closed until registered operations finish. Drop only
fences and attempts shutdown; it is not a join. Callers must transfer exclusive
ownership and not retain independently usable aliases to the TCP stream. Retained
lease clones no longer keep the socket open after a successful barrier.

A private per-generation `TcpFrameCodec` incrementally decodes one
frame at a time using `Packet::decode_with_limit`, with an explicit logical
unconsumed-input cap and independent outgoing-frame cap (each at most 16 MiB).
It holds one write permit across all partial syscalls for a QoS 2 action and
confirms the model only after the whole encoded frame is accepted locally.
Failure after beginning a write, including a race before confirmation, fences
the generation and reports an unknown effect. Encoding errors or an outgoing
cap violation occur before wire I/O but conservatively leave the already-begun
model exchange uncertain. Claiming a codec is atomic and requires that no raw
read or write has ever been admitted on that generation. Even an empty or
timed-out raw operation permanently prevents a framed claim; there is no verified
raw-to-framed handoff. A claim also prevents raw I/O and additional codec claims
on that generation. Dropping the codec fences the lease, even with no buffered
bytes, so discarded partial/pipelined input cannot be reinterpreted as a new
stream. Explicit retirement is required before rebinding.

The framed path can send a minimal CONNECT (nonempty client ID, keep-alive,
clean-session/start, and MQTT 5 session expiry), and apply a successful CONNACK.
It supports no credentials, Will or enhanced authentication. It rejects every
CONNACK property except one Session Expiry Interval rather than silently
ignoring flow-control, packet-size or other constraints. It rejects trailing
CONNACK body bytes and property lengths that do not exactly consume that body;
this local check does not harden the general packet parser. It pins the client ID
and TCP peer socket address across rebinds until explicit session reset. Socket
address pinning is deliberately restrictive for DNS changes, proxies and
clusters; **it does not authenticate the broker** or establish that a shared
client ID was not taken over. Applications must maintain exclusive client-ID
ownership and authenticated peer identity; plain TCP alone cannot establish
that trust. The bounded client-ID copy (up to 65,535 bytes) is outside the
session topic/payload budgets.

The codec emits packets; a future driver must apply them in order to the
session, validate packet state and properties, and handle negotiated limits,
aliases, subscriptions, and other packet families. Its outgoing PUBLISH subset
has no retain flag or MQTT 5 properties. The existing parser remains permissive
and this stage is not complete MQTT validation. The codec's ownership gate
protects its own TCP handles, not external aliases obtained before attachment.

This increment does **not** change `Client`, expose a usable public
`SessionClient`, or relax the bridge guard. Input or completion already
returned before retirement must still be checked against its session lease.
Frame limits do not include fixed read scratch, parser/encoding allocations,
vector capacity, transient copies, socket/kernel buffers, caller-held packets,
or other instances. A blocking write can hold the control-thread borrow, so
retirement may not run until it returns; no wall-clock bound is promised. A
future owner must set appropriate socket deadlines and provide a nonblocking
cancellation design before any stronger liveness claim. TCP shutdown and
syscall quiescence do not prove cancellation or joining of generic `Transport`,
TLS, Blood-owned socket I/O, or foreign calls.
The current bridge lacks an external cancellation-and-retirement handshake,
which is the practical blocker to safely rebinding it without the old I/O
mutating the new session. Integration also needs negotiated expiry and complete
packet/property validation.
The internal outcomes currently carry packet IDs; an eventual asynchronous/FFI
operation result also needs a non-reused correlation identity. The stage does
not implement full CONNECT/DISCONNECT semantics, message-property or message
expiry processing, production-client transport rebind, crash durability or
Blood FFI.
Loopback TCP tests exercise the coupled lease/session and framing stage for both
MQTT versions, including bounded fragmented/pipelined input, outbound QoS 2
and DUP replay on resume, an ambiguously completed PUBREC followed by resumed
PUBREL, and Session Present false with explicit inbound recovery. Other tests
hold a registered read through shutdown to prove the local barrier will not
finish until it exits, check stale generation rejection and verify EOF/timeout fencing.
Real `stem-mqtt-broker` tests exercise outbound QoS 2 resumption and a
both-directions QoS 2 exchange for both MQTT versions. The latter uses a
test-only SUBSCRIBE with a reserved packet ID; no integrated subscription API
or shared control-packet identifier allocator is provided. These are not a
complete production MQTT driver, general broker interoperability, concurrent
foreign I/O, TLS, or Blood bridge tests.
Injected-clock tests cover deadline boundaries and failed handshakes. The prior
scoped permit/framing review found no concrete defects but did not prove total
resources, TLS, or FFI safety. A later ownership review found unsafe framing
claims after completed raw operations and acceptance of trailing CONNACK body
bytes; both were reproduced and patched, with independent re-review pending.
The newer exclusive claim, framed handshake, endpoint/client-ID pinning and
real-broker integration require independent lifecycle, lock-order, protocol,
I/O-fencing and accounting review;
the existing QoS 2 bridge guard stays in place until the broader wire,
real-broker and Blood tests and reviews pass.
