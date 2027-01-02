# Experimental callback-free facade

This **unpublished, incomplete** UniFFI facade wraps the existing Rust MQTT
client and broker. It is not a native Blood implementation or a stable public
API. It currently exposes client connect, subscribe, publish, message
polling, unsubscribe and disconnect, plus an embedded broker and its existing
pull-authentication queue. The original simple constructors remain;
`client_options` and `broker_options` provide Rust defaults for the additional
`with_options` constructors. Options include client TLS, credentials, last
will, reconnect and limits, and broker TLS/mTLS, WebSocket listeners and
limits. Client WebSocket transport is not provided by the underlying client. The client queue drops its oldest
message on overflow; capacity zero disables it. A slow puller can observe that
loss instead of guessing: `dropped_messages` returns how many queued messages
were discarded since the client was created or `take_dropped_messages` was last
called, and `take_dropped_messages` returns the same value and resets it. Both
count the oldest message displaced by a full queue and the messages removed
when `enable_message_queue` shrinks the queue or sets it to zero; a message that
arrives while the queue is disabled is not counted, because the queue never
accepted it. The counter is per client, survives connect, disconnect and
reconnect, does not identify which messages were lost, and resetting it never
drops a queued message. This is additive: delivery behaviour is unchanged. The pull-auth queue counts
all outstanding requests (including pulled and resolved-but-not-reaped) against
its configured count, clamped to 4096, and a fixed 64 MiB logical byte budget.
Over-capacity or oversized new requests deny; requests wait at most 10 seconds.
The budget includes conservative CONNECT wire-packet, decoded-vector,
read-buffer, transport and credential reservations; it is not a total-memory
bound. Cancellation, disabling, stop/restart and auth-mode changes invalidate
pending decisions, and attachment rechecks the auth-mode generation. A zero
capacity disables the queue and restores the broker's `allow_anonymous` policy.
A focused independent re-review found no new concrete defects, but did not
run tests or prove concurrency/FFI safety; this is not production certification.

The facade also provides a **static exact-match topic ACL** and separate
bounded pull queues for broker events and message observations, plus queued
dynamic topic decisions. A partial protocol codec exposes frame decoding,
typed encoding/decoding for all 15 control-packet families through separate
APIs, bounded incremental frame buffering, typed MQTT 5 property blocks and
topic helpers (details below). An experimental
pull-style enhanced-auth path is present but has not received independent
security/concurrency review. It does **not** provide direct foreign callbacks,
a full protocol codec, or proven transport/FFI safety. An experimental
callback-free bridge to the blocking client is included, but it does not expose
the Rust generic `Transport` trait directly and is not reviewed or production
ready; see the [design note](../../docs/blood-blocking-transport-design.md).
It is not feature or API parity. Errors are mapped
to facade-owned variants with the original display text; Rust error variants are
not preserved. Do not expose an anonymous or unencrypted broker to untrusted
networks as a production service. **`tls_only` disables plain MQTT/TCP, not
the separate cleartext WebSocket listener**: leave `ws_port` unset when no
cleartext listener is acceptable. Skipping TLS certificate verification is
unsafe outside isolated testing.

### Partial protocol codec

`codec_decode_packet(input, mqtt5, max_packet_size)` parses one packet from a
byte vector and returns `None` for an incomplete frame. A successful result
reports its control-packet type, consumed length, and the original frame;
trailing bytes are left for the caller to handle. All 15 control-packet types
are recognized, but this function returns structured fields only for PUBLISH.
`codec_encode_publish`
encodes a `WirePublish` for MQTT 3.1.1 or 5.0. QoS 0 requires an absent packet
ID; QoS 1/2 require a nonzero ID. For MQTT 5, properties are supplied as one
complete length-prefixed MQTT property block (`[0]` for none); MQTT 3.1.1
requires an empty vector. Decoded property blocks are canonicalized, while
`DecodedPacket.frame` retains the exact original bytes.

The separate `codec_encode_control` / `codec_decode_control` functions expose
`WireControl` variants for PUBACK, PUBREC, PUBREL, PUBCOMP, PINGREQ, PINGRESP,
DISCONNECT and MQTT 5 AUTH. Their ACK/reason fields use ordered `WireProperty`
lists. Decoding returns the exact first frame and consumed length, `None` for
an incomplete frame, and an error for a complete unsupported packet family.
It uses the same maximum-first-frame-size and permissive Rust parser as
`codec_decode_packet`, and parses the frame twice, creating extra copies.
Encoding rejects zero ACK packet IDs, AUTH under MQTT 3.1.1 and MQTT 3.1.1
ACK/DISCONNECT fields that would otherwise be silently discarded. It does not
validate reason codes or property placement. The underlying decoder can accept
zero ACK IDs and extraneous body bytes, including bytes in PING frames; never
use successful decoding alone as protocol or security validation. Re-encoding
may canonicalize or drop such bytes; retain the original frame when exact
preservation matters. No foreign-callback or threading behavior is added.

`codec_encode_session` / `codec_decode_session` cover CONNECT, CONNACK,
SUBSCRIBE, SUBACK, UNSUBSCRIBE and UNSUBACK. CONNECT carries its own version;
on decode its `WireConnect.mqtt5` comes from the packet, regardless of the
function argument. On encode they must match. `WireConnectWill.properties`
carries the Will Delay Interval; a missing password is distinct from an empty
one. MQTT 3.1.1 CONNACK uses the Rust codec's MQTT 5-equivalent reason values:
0, 0x84, 0x85, 0x88, 0x86 and 0x87. Other values are rejected on 3.1.1
encoding to avoid lossy mapping. Likewise, the encoder rejects zero packet
IDs, empty subscribe/unsubscribe filter lists, non-default MQTT 3.1.1
subscription options, nonempty MQTT 3.1.1 properties or UNSUBACK reason
codes, and SUBACK codes not representable in 3.1.1.

The session decoder uses the same permissive parser, parses the frame twice,
and returns exact frame bytes separately. It may accept malformed input, such
as CONNECT reserved flags or extraneous body bytes; unknown MQTT 3.1.1
CONNACK return codes are mapped to a generic reason and may not re-encode.
Retain the original frame for exact bytes. Typed fields alone are not a
validation result; reason codes, property placement, topic validity, packet
state, and many other protocol rules are not comprehensively checked.

`CodecStream.new(max_packet_size, max_buffered)` is an incremental,
callback-free first-frame buffer, not a transport: both limits must be nonzero,
`max_packet_size <= max_buffered`, and `max_buffered` cannot exceed 16 MiB.
`feed` appends an entire chunk or rejects it without changing the buffer;
callers can split and retry a rejected chunk after consuming frames. `next`
returns and consumes one complete `DecodedPacket`, returns `None` for an
incomplete frame, and leaves buffered bytes unchanged on parse error. `clear`
discards buffered bytes explicitly but does **not** securely erase memory.
Supply the negotiated version on every `next` call; CONNECT carries its own
version. To get other typed families, pass the returned frame to the control
or session decoder.

The stream limit counts only unconsumed wire bytes. It does not bound vector
capacity, FFI input copies made before `feed`, parser allocations, frame or
payload copies, decoded values, or the number of streams. Methods serialize
with a synchronous mutex and do no I/O; no arbitrary-thread Blood FFI safety is
claimed. A consumed cursor avoids shifting the tail for every frame; occasional
compaction on a later feed can move buffered trailing bytes. Complete decoding
creates copies. The stream inherits the underlying parser's
permissive behavior and is not an authentication, protocol-conformance,
backpressure or resource-safety proof. No foreign transport callback is added.

`codec_encode_properties` and `codec_decode_properties` convert a complete
MQTT 5 length-prefixed property block to and from an ordered list of
`WireProperty` variants covering all 27 identifiers supported by `mqtt-proto`.
Order and duplicates are retained; an empty `AuthenticationData` value is
present-empty, while omitting that variant omits the property. These helpers
can prepare or inspect the property block on `WirePublish`. Decoding rejects
trailing bytes, truncated data and unknown identifiers. Encoding enforces
wire-length limits and rejects NUL in strings and oversized variable integers.
Re-encoding can canonicalize length encodings; retain the original bytes if
byte-for-byte preservation matters. The helpers do not enforce which properties
or values are legal on a given packet, duplicate rules, or authentication
semantics. The caller must enforce those rules. Property lists and FFI copies
have no facade-level byte/count budget; do not treat these helpers as bounded
parsers for untrusted input.

The frame limit applies to the **first frame**, not the supplied vector, FFI
copies, decoded properties, temporary allocations or caller-held results; it
is not a total-memory limit. The functions follow the existing Rust parser,
which is **not a complete MQTT semantic or security validator**: it does not
establish negotiated state, authenticate peers, validate every packet's
property placement, or replace a conforming broker/client. Topic-name,
filter-syntax and filter-match helpers mirror the Rust helpers: matching does
not validate inputs, and filter syntax does not independently validate shared
subscription groups. Typed packet coverage does not provide strict validation,
complete Rust codec feature/API parity or complete MQTT validation.

### Experimental foreign-owned QoS 2 session

`ExperimentalQos2Session` is a separate, narrow callback-free driver for a
Blood-owned byte stream. It supports QoS 2 PUBLISH/PUBREC/PUBREL/PUBCOMP and
persistent-session resumption with MQTT 3.1.1 or 5.0. It is experimental and
is not a full client: there are no subscriptions, QoS 0/1 operations,
keepalive, credentials, Will, retain, or MQTT 5 message properties. It sends a
zero keepalive and rejects unsupported packets and properties. The `peer_label`
is a caller-supplied identity assertion, not broker authentication; the caller
must validate the actual endpoint, TLS certificate and transport itself.

1. Construct the session with `max_in_flight` in 1–4096 and `max_bytes` in
   1–16,777,216, then `attach(clean_start, expiry)` and `start_connect`. Send the
   entire returned frame in order and call `complete_write` with `true` only
   after all bytes are accepted. Report any partial or failed write as `false`.
2. Check the `input_remaining` capacity snapshot and read no more unless the
   caller can retain excess. After issuing CONNECT and before each foreign
   read, call `begin_read`; after it ends, pass the exact bytes and token to
   `complete_read`. A response may arrive before the CONNECT write completes.
   Call `poll` until it reports the connection, then `publish`, repeatedly
   service `next_write`, and `poll` for
   operation outcomes. Always pair the original generation and tokens with
   their own I/O; no token is an authentication credential.
3. On EOF, timeout, cancellation, failure or deliberate reconnect, call
   `begin_retirement`, **close the old transport and join every foreign read and
   write**, and report all outstanding completions. Only then call
   `acknowledge_retired`. It is a caller assertion: Rust cannot verify socket
   closure or prevent previously returned bytes being written later. A late
   read or unprocessed/invalid bytes may require an explicit uncertain reset.
   If CONNECT was issued but its CONNACK was not reconciled, a reset is always
   required: a later Session Present could refer to a different broker session.
4. Drain `poll_retired` in order. Then choose one path:
   - **Resume:** If reconciliation succeeds and no reset is required, reattach
     with the same identity and clean start disabled. Resume exchanges only
     when the broker confirms Session Present. Do not call the recovery or
     discard methods on this path.
   - **Reset:** If required or deliberately abandoning the session, transfer
     unreconciled events with `recover_unprocessed`. Drain all held inbound
     messages with `recover_unsettled`. Taking even one message permanently
     prevents resumption. Then call `discard_uncertain`; it returns **all**
     abandoned outbound operations, including never-attempted ones.
     `may_have_been_sent` flags possible remote effects, not confirmed delivery.
     Use clean start or a fresh client identity as appropriate. The broker must
     confirm a fresh session (Session Present false) after reset.

Up to 16 sessions are admitted per loaded facade library. `max_bytes` is an
independent limit on each of three logical budgets: outbound messages, held or
queued inbound messages, and queued peer events (each charges topic plus
payload bytes). `max_in_flight` likewise applies separately to these groups,
not as a single shared total. Wire input and individual output frames each
have a separate 256 KiB cap. Oversized PUBLISH frames are rejected before
admission. Allocator overhead, FFI copies, returned vectors, foreign buffers,
TLS and kernel buffers are outside those limits. State is in memory only, not
crash-durable. The Blood 0.0.29 Linux x86-64 test exercises a real broker and
Blood-owned sockets across QoS 2 resume for both protocol versions; it does not
establish full interoperability, arbitrary-thread FFI safety or production
readiness. Independent integration review remains required.

### Opt-in durable foreign QoS 2 session (experimental)

`DurableQos2Session` is a **separate, explicit opt-in**, not a change to
`ExperimentalQos2Session` or `BridgeClient`. The generated API has the same
shape on supported build targets; construction, recovery and export return
`DurableQos2Error::UnsupportedPlatform` outside Linux. This narrow QoS 2 subset
still has no subscriptions, QoS 0/1 operations, keepalive, credentials, Will,
retain or MQTT 5 message properties. It is not a full client and remains
subject to independent protocol, storage and FFI review.

* `create_new(path, config)` exclusively creates an absolute, direct final
  path on verified healthy storage. It never replaces an existing path.
  `recover_existing(path, config, storage_revalidated, old_io_quiesced)`
  opens only an existing matching journal; both booleans must be true. They are
  **caller attestations**, not tests performed by Rust. The pinned peer label
  is an assertion, not broker or TLS authentication.
* The deployment must prevent rollback, uncooperative writes and path
  replacement, including symlink replacement during open. The parent must
  already be durably linked and exclusively controlled; the final path must
  not be a symlink. Journal files require owner read/write and no group/world
  access. After an unclean exit or storage I/O error an operator must
  independently remediate and revalidate the storage. Reading cached bytes or
  syncing a new file descriptor does not prove that writeback EIO was repaired.
* The caller must fence, close **and join** every old socket operation, task,
  process, inherited descriptor and buffered write before affirming old-I/O
  quiescence. Neither `acknowledge_retired` nor an attestation closes sockets
  or proves this. After fork, child processes must promptly close inherited
  journal descriptors; copied owners are PID-fenced and inherited descriptors
  can retain advisory locks. These rules also apply after a crash.
* `start_connect` and `next_write` return whole frames only after durable
  intent; report completion only after all bytes are accepted, and report a
  partial or ambiguous write as false. `begin_read` commits input intent
  **before** foreign I/O may consume bytes; pair it with the original
  generation and `complete_read`. Do not issue a write while a foreign read is
  outstanding: `next_write` returns none until it completes. A zero-byte report
  is valid only after the caller has actually joined the read and knows it
  consumed no bytes; EOF and failure require retirement. Bound reads using
  `input_remaining`. Deferred input and retired reads are never silently
  treated as reconciled. A crash with an unresolved read fences recovery,
  including a potentially lost negative PUBREC. MQTT 5 can also terminate a
  written PUBLISH with a negative PUBREC that discards the exchange, so
  **any MQTT 5 PUBLISH that was written while its PUBREC was never durably
  observed is fenced on retirement and recovery**, even without an
  outstanding read: `Session Present` does not prove the peer retained a
  rejected exchange, and retransmitting it could turn a rejection into a
  publication. Recovery then reports the operation through `abandon_operation`
  as `UnknownEffect` with `may_have_been_sent`; acknowledge it and reset before
  new work. An abandoned packet identifier is quarantined: a reset alone does
  not release it, only a CONNACK that confirms a fresh session (`Session
  Present` false) does, so an identifier can never collide with an exchange the
  peer may still hold.
  A lost session (`Session Present` false) or an unresolved read is likewise
  never resumed blindly. Replaying a PUBREL after an observed PUBREC stays
  unambiguous and is retransmitted normally.
* `publish` takes a caller-selected, strictly increasing nonzero operation ID.
  `snapshot` returns stable unacknowledged operation outcomes, delivery IDs,
  held inbound messages, unresolved outbound operations, and operation/delivery
  high-water IDs (zero before any are allocated). Choose future operation IDs
  above the persisted high-water mark, including after outcomes are ACKed.
  Snapshots can copy
  sensitive topics and payloads and incur FFI memory outside logical budgets.
  `acknowledge_delivery` and `acknowledge_outcome` durably acknowledge only the
  named effect. Delivery is at least once until ACK. A lost or failed ACK return
  has an uncertain outcome. Exactly-once external side effects require an
  atomic application transaction or idempotency using the stable delivery ID.
* `acknowledge_retired` succeeds only after the durable retirement record has
  been committed; a retirement blocked by journal backpressure can be retried
  but never detached early.
* On failure call `begin_retirement`, stop and join foreign I/O, report all
  registered completions, then `acknowledge_retired`. Unresolved input and
  session loss require explicit uncertainty handling: inspect the snapshot,
  `acknowledge_uncertain_input`, `recover_held` or `abandon_operation`, ACK the
  resulting deliveries/outcomes and `reset_uncertain`. `UnknownEffect` may
  include a remotely applied operation; it is not success or a rollback. A
  lost CONNECT response and finite MQTT 5 expiry are conservatively fenced
  where prior broker-bound state cannot safely be resumed.
* The journal is limited to 128 MiB and 65,536 records and has **no
  compaction**. Count and byte reserves backpressure new work to retain room
  for crash fencing and explicit cleanup. Existing full journals may be
  recoverable only through `DurableQos2Export.open`, which exposes a validated
  locked read-only snapshot and cannot acknowledge or resume. `close` releases
  the journal lock only after retirement; it does not close foreign sockets.
  Wire input and individual output frames each have separate 256 KiB limits.
  Raw peer input and not-yet-admitted staging are budgeted **independently**,
  so one full permitted frame can always be assembled and, separately, one
  full permitted frame can wait for application acknowledgement: retained
  wire memory is bounded by 256 KiB + 256 KiB, excluding the journal, FFI,
  allocator, TLS and kernel buffers. If a frame can never be completed (the
  buffer is full and its declared length still exceeds the bytes present) the
  driver durably fences input instead of waiting forever — including when the
  remaining-length field itself is truncated. A retransmission of an exchange
  the driver still holds awaiting PUBREL is validated against the held copy
  before any staging capacity is spent: a matching copy is deduplicated (no
  retention or staging capacity used) and a mismatching copy is a protocol
  error that fences input, so it can neither starve fresh admissions nor block
  the acknowledgement that releases that exchange. Once the exchange has been
  released towards the peer, the peer may reuse that packet identifier for a
  new message: such a PUBLISH takes the normal admission path and receives a
  fresh delivery identifier even if the payload happens to match. MQTT 5 advertises both a Receive Maximum
  and a Maximum Packet Size of 256 KiB; a peer that outruns application
  acknowledgement is fenced with a durable input-loss report rather than
  silently dropped, and callers apply backpressure by not reading beyond
  `input_remaining`. MQTT 3.1.1 cannot negotiate either limit and overflow
  fails closed. None of these limits bounds foreign, FFI, allocator, TLS or
  kernel memory.

Linux x86-64 tests currently exercise real Blood-owned sockets against the
project broker, including separate Blood processes killed after PUBLISH and
after a registered read consumed PUBREC. A separate local scripted peer also
covers a consumed but unreported negative PUBREC. They do not prove power-loss
safety, Linux writeback-EIO repair, true fork behavior, all protocol cut points,
arbitrary-thread FFI safety or production readiness. See the [design and
remaining verification plan](../../docs/foreign-qos2-crash-durability-design.md).

### Experimental callback-free blocking transport bridge

`BridgeClient` adapts the Rust blocking client to bytes supplied by the Blood
application. `bridge_options(client_id, mqtt5)` creates settings; construct a
bridge, start one operation, then repeatedly service `take_write` and inbound
bytes while polling `poll_result`. `input_remaining` is a capacity snapshot:
do not read more from the external transport than can be fed unless the
application can retain and retry the excess. `feed_input` appends all bytes or
rejects the chunk unchanged; `finish_input` marks EOF *after* accepted bytes.

Each `take_write` is delivered once and remains in flight until the caller
reports actual transport acceptance using `complete_write(id, count, false)`.
Partial writes are supported and produce subsequent requests. The caller must
preserve byte order, handle its transport's flush semantics, and report only
bytes actually accepted. A failed, zero-length or oversized completion makes
the bridge transport terminal (the bridge may then require message draining).
A timed-out or failed write can already have changed the external
transport: **never retry unknown-effect bytes on a new session**. Close the
external transport and discard stale completions. Request IDs are predictable
and non-reused across bridges within one loaded library copy; they are not
authentication tokens or transferable across processes or library copies.
`take_write` returns `None` after closure; check `poll_result` for the terminal result.

A bridge owns one dedicated Rust OS thread, not a Tokio worker or foreign
callback. Up to 16 workers are admitted per loaded copy of the library, with
no shared cap across copies. Commands are single-flight and a result must be
consumed before starting the next. A command failure without queued messages returns `Failed` and closes the
bridge. If messages are queued, it returns `DrainRequired` instead: close the
external transport, consume the result, and repeatedly start and consume `poll`
operations. Each `Polled(Some(message))` returns a queued message without I/O;
continue until `Drained`, which closes the bridge. Only `poll` is accepted in
this state. Draining or explicit close is necessary to release the worker; no
time limit is imposed on the application. An acknowledged message can still be
lost if the application explicitly closes, drops the handle, fails to consume
or persist a returned message, crashes, or encounters an FFI failure.

A requested graceful disconnect returns `PendingMessages(count)` instead of
sending DISCONNECT if messages are queued; poll those messages and retry the
disconnect. Invalid submissions are rejected without starting work.
`close` or dropping the last handle discards any queued messages, wakes the worker and prevents new work,
but does not close the application's socket, join the worker, preempt foreign
I/O, or undo already accepted bytes. Cancelling one operation without closing
the bridge is not supported. The application must keep polling the blocking
client (including for keepalive), and must supply a reliable ordered duplex
transport. The bridge supports QoS 0/1 publishing and subscriptions only;
it rejects a QoS 2 subscription locally. Because the blocking client does not
track inbound QoS 2 packet IDs, the bridge also fails terminally on an incoming
QoS 2 PUBLISH or PUBREL without sending PUBREC/PUBCOMP, including on resumed
sessions; already queued messages remain drainable. The bridge checks MQTT 5
PUBACK and UNSUBACK reason codes and rejects SUBACK over-grants or wrong
single-filter reason counts. MQTT 5 PUBACK `0x10` (no matching subscribers)
and UNSUBACK `0x11` (no subscription existed) are successful outcomes; these
are not claims of subscriber delivery. MQTT 3.1.1 UNSUBACK has no reason codes.
These checks do not make the underlying permissive parser a complete MQTT
validator.

Per bridge, the inbound FIFO is at most 65,536 logical bytes, a pulled write
is at most 16,384 bytes and one is in flight, an incoming encoded packet is at
most 262,144 bytes, and the opt-in inbox is at most 256 messages / 262,144
logical topic-plus-payload bytes. A command's payload is at most 65,536 bytes
and text fields at most 4,096 bytes; CONNECT password and Will payload are at
most 65,535 bytes by MQTT wire encoding. Configured ACK and per-write timeouts are
1–30,000 ms; polling waits at most 30,000 ms. A partial write starts another
per-write deadline, so these do **not** bound overall operation time. The
worker cap, queue and inbox limits exclude allocator overhead, read-ahead,
parser and FFI copies, caller-owned buffers, transport/TLS state, messages held
by callers, OS thread stacks and other library instances. They are not a
total-memory or wall-clock bound.

The application owns the socket and **must authenticate and verify TLS peers**
when appropriate; the bridge does not provide TLS. The Blood real-socket test
currently covers cleartext MQTT on Linux x86-64, not custom TLS, arbitrary
foreign threading or all lifecycles. The bridge and new blocking-client limits
require independent security, concurrency, resource-accounting and FFI review;
tests are not proofs. Do not mark the FFI services shareable on this basis.

### Experimental queued enhanced authentication

`Client.with_queued_auth(options, method)` selects MQTT 5 pull decisions; the
broker uses `configure_enhanced_auth_queue(capacity)`. Start the connection
with `Client.start_connect` and service both endpoints' `next_enhanced_auth_request`
queues on the same Blood thread, then poll the operation handle. Client phases
are Initial, Challenge and Verify. For Initial/Challenge, `allow = true` sends
optional response data; for Verify it accepts the server only with `data = None`.
Broker decisions are Continue, Success or Failure. `None` data omits the MQTT
property; `Some(empty)` sends a present-empty property. Request IDs are
non-reused within their queue instance; client attempt IDs are scoped to one
client, broker attempt IDs to one loaded broker library. Attempt IDs are
predictable and are not authentication tokens.

These are hooks, **not an implementation or certification of SCRAM or any
other method**. The application must generate fresh per-attempt initial data,
isolate concurrent transcripts, validate the entire method and server-final
transcript, and bound and expire any state it retains. Wrong or missing
verification must deny. The queue path has not yet received independent
security/concurrency review and is not ready for production use.

The broker caps queued attempts and decisions at 1,024 and uses a shared
64 MiB logical budget. Each client has its own one-attempt/one-decision queue
and a separate 64 MiB budget; there is no process-wide client budget. A lease
stays charged across rounds, peer reads, and broker Will admission until
attachment; decisions stay charged until reaped. The conservative reservation
includes retained CONNECT/options, request/response data, a 132 KiB AUTH frame
limit and amplified property-vector slots, plus transport/read-ahead reserves.
Queued client AUTH **and CONNACK** frames and queued broker AUTH frames over
132 KiB are rejected even when the general packet limit is larger. The broker
monitors peer EOF with bounded read-ahead; the client applies backpressure but
may not detect EOF while waiting for a decision. A request times out after ten
seconds; the enhanced exchange is limited to 30 seconds, excluding subsequent
broker Will policy admission. Queue/mode changes and disconnect/stop cancel
pending enhanced-auth decisions and fence activation/attachment. A separate
Will decision already pending may continue until it resolves or times out;
its old enhanced-auth reservation remains charged until the connection is
reaped. A rejection write/shutdown has a separate 20-second timeout. Overflow,
late, duplicate, missing and cancelled decisions fail closed. These limits are **not a total
memory bound**: allocator overhead, read-buffer spare-capacity growth,
pre-admission parsing, some transport state, transient/FFI copies and
consumer-held values are excluded. Runtime scheduling and cleanup are not
wall-clock bounded. Dropping an operation handle does not cancel its task.

### Topic ACL and notification queues

Use `Broker.with_acl` to construct a broker with its policy already installed;
without an installed policy the underlying broker allows topics. A rule grants
publish and/or subscribe for one exact client ID and one exact topic name or
filter. Unmatched operations are denied, and an empty policy denies all topics.
The subscription rule `sensors/+` grants that *exact filter*, not other
filters or publish names. For shared subscriptions, enter the inner filter,
not the `$share/<group>/` prefix. There is a 4096-rule maximum. Invalid
replacement leaves the prior policy unchanged. A replacement does not revoke
checks already in flight; a Last Will is authorized at CONNECT, not again at
will delivery. MQTT QoS 0 has no acknowledgement, and MQTT 3.1.1 cannot report
all publish authorization failures; a successful publish call is not proof
that an unauthorized publication was delivered.

### Queued dynamic topic authorization

Before starting a broker with no synchronous ACL installed, call
`configure_topic_queue(capacity, max_bytes, timeout_ms)`. A consumer polls
`next_topic_request` and answers `resolve_topic_request(id, allow)`. Requests
cover PUBLISH and SUBSCRIBE filters and Will admission at CONNECT; shared
subscriptions supply the inner filter. Will admission is reported as Publish,
with no separate flag to distinguish it from an ordinary publication. A Will is
not reauthorized at delivery.
Decisions are bounded by **all outstanding** requests, including those
already pulled or resolved but not yet reaped: capacity is 1–4096 and
`max_bytes` is 1–64 MiB. Each reservation charges twice the complete encoded MQTT
packet size (including PUBLISH payload, CONNECT/Will and properties, or all
SUBSCRIBE filters), to allow for retained backing and decoded copies; it also
charges the existing read-buffer capacity, 4097 bytes reserved
for pipelined read-ahead, decoded property/filter vector slots, transport
read-ahead reservations for TLS/WebSocket, and request client-ID/topic bytes.
WebSocket reserves the configured maximum MQTT packet size plus 1024 bytes;
TLS reserves at least 64 KiB and at least that packet size plus 1024 bytes.
A smaller budget denies such requests even for a short topic.
This conservative logical accounting is **not a total-memory bound**: it
excludes allocator overhead, some decoded metadata, read-buffer spare-capacity
growth, pre-admission parsing, transient copies and copies retained by foreign
consumers. Timeout must be 1–30,000 milliseconds; configurations outside
that range are rejected without replacing the prior queue configuration. Overflow, oversize, timeout, cancellation and broker shutdown fail
closed; unknown, unread, duplicate and late IDs cannot be resolved. Stop denies
pending requests; restart keeps configuration but never reuses IDs. Reconfiguration is
only accepted while stopped and while no synchronous ACL is installed.
`set_topic_acl` switches from queued mode to synchronous policy and invalidates
pending decisions; switching back requires a new broker.

Queued SUBSCRIBE authorizes filters in order, then commits the batch. A packet
has one overall decision timeout, not one full timeout per filter. To bound
commit work, queued mode rejects a SUBSCRIBE with more than 256 filters or
more than 64 KiB of combined filter text with quota-exceeded for every filter
(MQTT 3.1.1 maps this to its generic failure). Existing synchronous ACL mode
is not subject to these new limits. Connection takeover, broker stop or an
observed peer EOF cancels pending decisions, including Will admission. While
waiting, the broker preserves up to 4097 additional pipelined bytes in order,
then applies backpressure until the decision; it does not disconnect a client
merely for sending more data. Once that allowance is full, an EOF behind unread
pipelined data cannot be observed until the decision or timeout lets the broker
resume reading. For fairness, readable input is prioritized for at most 16
consecutive reads before a decision-first poll. A ready decision may therefore
win even when an EOF is ready or hidden behind unread data; peer close is not
an unconditional cancellation guarantee. The configured deadline bounds the
decision wait to at most 30 seconds, although task scheduling and cleanup can
occur later. The core uses a short synchronous commit gate and existing internal
locks; it does not wait on a foreign decision under these locks, but is not
lock-free.

### Single-threaded decision orchestration

The generated async wrappers block the calling thread. They do not mark their
foreign services `shareable`; a worker `fork` using them was rejected by Blood
0.0.25, and no `shareable` assertion was added. As an alternative for one
Blood thread, `Client.start_connect`, `start_subscribe`, `start_publish`, and
`start_unsubscribe` start an operation on the Rust Tokio runtime and return an owned
`ClientOperation`. The caller can service broker queues, then use `poll` or
`wait(timeout_ms)` to retrieve its result. The start wrapper still blocks until
it has submitted the operation, and `wait` blocks its caller for up to the
requested duration; neither should be mistaken for a Blood async scheduler.

Only one started operation may run per client; a second start fails while the
slot is occupied. `poll` returns None while pending; `wait` returns None on a
wait timeout without cancelling the operation. Only one result consumer at a
time may poll or wait. Completion or failure is consumed once, and subsequent
reads fail. Dropping the operation handle **does not cancel** the underlying
operation or release the slot early: the task retains the client and runs to
completion on its Tokio runtime, and its result is discarded if unobserved.
MQTT effects may happen even after the caller drops the handle. For MQTT 5,
`Unsubscribed` requires exactly one success reason (0x00 or 0x11). Rejection
or malformed reasons preserve the subscription for reconnect. MQTT 3.1.1
UNSUBACK has no reason codes. Aborting the
runtime can terminate the task without a result. The existing direct methods
are not serialized by this slot; do not mix direct client operations with a
started operation on the same client without separate coordination. The slot
is per client, not a process-wide task or byte limit. Normal client packet,
timeout and connection constraints still apply.

On Blood 0.0.25 and 0.0.26, the single-thread smoke test exercises queued
authentication with credentials, Will admission, SUBSCRIBE and QoS 1/2
PUBLISH allow/deny without invoking a Blood callback from a broker worker. This
is not evidence that concurrent Blood FFI calls are safe; it also does not
constitute a security proof of the authentication queue.

A packet or Will committed before stop can finish callbacks and delivery after
stop or restart. Stop fences new commits, not already admitted continuations;
applications needing quiescence must coordinate callback completion separately.

Event and observation queues are independent. Each requires capacity 1–4096
and an explicit positive maximum for combined string/payload bytes per event.
A full or oversized queue drops the **new** event; the corresponding saturating
drop counter makes this observable. Replacing a queue drops pending events and
resets its counter; no separate disable operation is exposed yet. The queue's
stored payload bytes are bounded by capacity × maximum event bytes, plus
metadata; that bound does not include transient copies or foreign decoding.
The bridge uses `try_send` and does not wait for a consumer or call Blood from
broker workers. The existing broker still takes short internal mutexes and
copies message payloads before invoking the bridge, so the complete broker path
is not lock-free or zero-copy.

Authentication decisions must be serviced while a connection is in progress.
The started-operation path permits this on one Blood thread, but the existing
authentication queue has the accounting and review limitations noted above.
The facade never invokes a foreign Blood callback from a broker worker.

## Verification

The Blood package gate passed on Linux x86-64 with Blood **0.0.30**
(`#b47e811c`, store vintage `#0a10e4f8`) and the generator commit below:
37 compiled and linked Blood facade tests and both local `.Path` and pinned
`.Git` consumer tests (four each) passed, along with generated-source comparison,
`blood check` and `blood lint`. Lint emitted advice for generated code. The
`.Git` consumer uses a disposable local repository, not a public fetch.

The strict release gate previously passed on Linux x86-64 with Blood **0.0.29**
(`#60aab0c7`, store vintage `#0a10e4f8`) and `uniffi-bindgen-blood` 0.1.1
at commit `4f6922aa6f6d74845334666ec45d5e20a2afb544`: 28 compiled and linked
Blood facade tests and both local `.Path` and pinned `.Git` consumer tests
(two each) passed, as did `blood check` and `blood lint`. Lint emitted advice
for generated code. This does not verify public Git fetching or Blood Bank
indexing; the matching native library remains a separate build.

Earlier runs on Linux x86-64 with Blood 0.0.25, 0.0.26 and 0.0.28 and `uniffi-bindgen-blood` 0.1.1
built from commit `4f6922aa6f6d74845334666ec45d5e20a2afb544`, the following
passed two Rust unit tests, six codec tests, sixteen Rust socket tests and
fifteen compiled and linked Blood tests:

```sh
nu scripts/test_blood_facade.nu /absolute/path/to/uniffi-bindgen-blood
```

The Blood tests cover MQTT 5 QoS 0/1/2 publish/receive, MQTT 3.1.1 anonymous
connection denial, trusted TLS publish/receive, rejection of an untrusted
server, TLS-only plus a configured WebSocket listener, exact ACL allow/deny,
notification delivery and overflow, dynamic QoS 0 policy allow/deny/timeout,
started operations with pull authentication allow/deny, Will admission,
SUBSCRIBE and QoS 1/2 authorization, unsubscribe, and invalid settings.
Additional Blood tests exercise mTLS with a trusted client certificate and
missing-certificate denial, reconnect with subscription replay after a broker
restart, and MQTT packet exchange through the broker's WebSocket listener
using a narrow raw-socket fixture. The underlying client still has no WebSocket
transport. The Rust tests additionally exercise dropping an in-flight operation
handle and queue saturation on a single-thread runtime. The runner needs
OpenSSL to create disposable loopback certificates and keys in its
temporary directory; it also runs `blood check` and `blood lint` (lint reports
advice for generated code). Other targets remain unverified.

A local, **unpublished and incomplete** provider can be generated into a new
output directory:

```sh
nu scripts/stage_blood_facade.nu /absolute/path/to/uniffi-bindgen-blood /new/output/directory
nu scripts/test_blood_consumer.nu /absolute/path/to/uniffi-bindgen-blood
```

The second command stages a temporary namespaced library and tests it as a
separate `.Path` dependency with an explicit `allow_ffi` grant (verified with
Blood 0.0.25, 0.0.28 and 0.0.29 on Linux x86-64). On Linux it
sets both `LIBRARY_PATH` and `LD_LIBRARY_PATH` to the staged `vendor` directory;
consumers of that staged provider must likewise arrange linker and loader paths.
The script also tests a pinned `.Git` dependency from a disposable local
repository with the same package subdirectory and no bundled shared library.

Published consumers need none of that on Linux x86-64: `packages/blood/stem_mqtt`
pins a static native archive in `Ffi.archives`, and Blood downloads, verifies and
links it, so `blood pkg add` alone is enough. That archive is built and
pin-checked by `nu scripts/ci/blood_native_archive.nu`, and
`nu scripts/test_blood_plugin.nu --tag <tag>` verifies a published install in a
stripped environment. Other targets still build a library locally. Nothing here
proves Blood Bank indexing or runtime behavior outside the tested platform. See
`docs/blood-bindings-status.md` for the boundary probe and remaining gates.

## Loopback benchmark (not a comparison)

```sh
CARGO_NET_OFFLINE=true nu scripts/bench_blood_facade.nu /absolute/path/to/uniffi-bindgen-blood
```

This builds the Rust facade with Cargo's release profile and runs a Blood
release program. One local broker and client exchange 32-byte messages through
the generated wrappers: 20 warm-ups, then 200 sequential publish-and-receive
round trips for each QoS. It includes FFI, Tokio scheduling, the broker and
loopback TCP; it is not a generator-only microbenchmark, a concurrency/load
test, or a comparison with another binding. Four illustrative runs on Linux
x86-64, AMD Ryzen 7 5800X, Rust 1.101.0, Blood 0.0.28 and generator 0.1.1 at
`4f6922aa6f6d74845334666ec45d5e20a2afb544` reported:

| QoS | mean ns/round trip per run (200 per run) |
| --- | --- |
| 0 | 21,929; 21,295; 21,540; 21,782 |
| 1 | 35,801; 35,433; 34,424; 35,136 |
| 2 | 65,621; 61,742; 67,430; 78,218 |

These are single-machine observations with no statistical comparison, TLS,
remote network, large-payload, allocation or memory measurement. They do not
establish a performance improvement or production capacity.

### MQTT 5 session expiry

An omitted Session Expiry Interval defaults to zero even with clean start
false. Call `Client::set_session_expiry_interval(Some(seconds))` before the
first admitted connect attempt; `None` omits the property, zero requests expiry
on disconnect, and `u32::MAX` requests no expiry. Pair a positive interval with
clean start false and a stable client ID to resume. The setting is immutable
after the first attempt and reused by reconnects; explicit expiry is rejected
for MQTT 3.1.1. `BridgeClient::with_session_expiry` provides the equivalent for
custom transport bridges without changing `BridgeOptions`. Broker policy and
client replay/durability limitations still apply.
