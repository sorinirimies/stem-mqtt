# Proposed callback-free Blood transport for the blocking client

**Experimental implementation; not independently reviewed or a claim of full
parity.** The facade now has a callback-free `BridgeClient` byte-queue adapter
on a dedicated Rust thread, with opt-in blocking-client limits and tests. It
is not a direct Rust `Transport` trait binding. `CodecStream` remains a
separate framing helper, and the asynchronous facade uses its own network
transports. See the facade README for exact API limits and exclusions.

## Why a bounded-queue shim is not enough

The blocking client's `Transport` is synchronous `Read + Write` plus
`set_read_timeout`; `Client::connect`, QoS 1 publish, subscribe, unsubscribe
and polling execute blocking operations. Calling any of these directly from a
Tokio worker or waiting for Blood code through a foreign callback would violate
the intended execution model. The alternative below uses a dedicated Rust OS
thread and explicitly pulled/pushed bytes; no foreign callback enters Rust.

More importantly, bounding just that bridge would not bound the **client**.
The original blocking-client `connect` calls `Packet::decode`, which accepts an
announced frame up to the MQTT protocol maximum (268,435,460 bytes including
header), without a per-client frame limit. While an operation waits for its ACK,
incoming PUBLISH messages are copied into an `inbox: VecDeque<Message>` with
no message-count or byte limit. `baseline_announced_maximum_packet_is_not_rejected_early`
and `baseline_messages_accumulate_in_inbox_while_waiting_for_ack` in
`mqtt-client-blocking` exercise these facts without allocating a huge frame or
claiming a memory bound. These tests characterize current behavior, not a
promise to keep it. They should change when limits are intentionally added.
Packet construction, parser allocations, transport state and FFI copies can
also consume memory outside any future queue limits.

A bridge cannot enforce internal limits by controlling chunk size: the client
can repeatedly read bounded chunks into its packet buffer or inbox. A new Rust
`connect_with_limits` opt-in now caps encoded first-frame size and logical
inbox bytes/count; the legacy constructor is unchanged. The new limits fail
closed but exclude allocations, transient copies and several other memory
classes, and have not yet received independent review. A queue-only shim would
still not bound total memory. The experimental `BridgeClient` exposes a subset
of blocking-client operations through byte queues; it is not production ready
or a total-memory bound.

## Architecture and remaining review

1. **Partially implemented:** opt-in Rust `Client::connect_with_limits` checks
   first-frame size as soon as the length header is available, and limits
   inbox count and topic-plus-payload logical bytes, including during ACK waits.
   Limit errors prevent further transport I/O, but already queued messages
   remain drainable with `poll`; the limited constructor requires CONNACK first
   and returns before parsing coalesced later frames. This addresses an
   independent review finding that acknowledged messages could otherwise be
   lost on overflow, including inside CONNECT. Legacy `connect` retains its
   existing behavior. Tests cover coalescing, acknowledgement and drain,
   oversized headers, count/byte overflow and a real broker. Re-review of the
   fix and excluded parser/caller-held copies remains necessary; these limits
   do not bound total memory.
2. The bridge owns each blocking client on a dedicated Rust OS thread, never a
   Tokio worker. It caps workers per loaded library copy and bounds commands, operation
   handles and command payloads. Admit at most one client operation at a time;
   expose nonblocking polling of its result. Handle spawn failure and ensure
   shutdown wakes all waiters. Dropping an operation must have explicit
   semantics and must not silently cancel already-performed MQTT effects. A
   failed command with queued messages enters a poll-only drain state; the
   caller must drain or explicitly close to release its worker. A requested
   graceful disconnect reports a queued-message count rather than discarding it.
   Bridge subscriptions are limited to QoS 0/1; incoming QoS 2 PUBLISH/PUBREL
   are rejected without PUBREC/PUBCOMP because the legacy client does not
   track incoming QoS 2 identifiers. Checked methods inspect MQTT 5 PUBACK and
   UNSUBACK outcomes and validate single-filter SUBACK cardinality/grants,
   without changing the legacy methods' historical reason-code behavior.
   The session-recovery gap and requirements for a bounded QoS 2 implementation
   are recorded in [the QoS 2 design note](blood-qos2-recovery-design.md).
3. The bridge models transport input as a bounded byte FIFO into which the application
   **pushes bytes already read**. `Read` drains that FIFO and uses a condition
   variable for the timeout requested by `set_read_timeout`; an ordinary read
   timeout must not discard bytes arriving later. EOF must follow earlier
   accepted bytes, be distinguishable from timeout, and be terminal. Reject an
   over-capacity feed atomically so the application can retain and retry it.
   This avoids a stale foreign read completing after a timed-out request and
   losing bytes, but does not stop or cancel the application's own I/O.
4. The bridge models transport output as bounded ordered chunks. A pulled chunk remains
   charged while in flight; only an explicit completion reports how many bytes
   the application actually accepted. Define partial writes, `flush`, errors,
   non-reused request identities, deadlines and one active consumer. A lost or
   late completion must not be interpreted as a guaranteed unsent write: the
   byte stream may already have changed. Timeout, invalid completion, dropped
   transport or shutdown should fence the instance terminally and require the
   application to close its external transport. Do not retry unknown-effect
   writes on a new session.
5. The foreign application owns connection establishment, authenticated TLS,
   socket lifetime and byte delivery. Its own blocking I/O must not prevent it
   from servicing bridge queues or operation completions. A thread or external
   I/O call already executing may not be preemptible; Rust must not promise a
   wall-clock cleanup bound. `shareable` Blood FFI entry is not assumed.

Every bound must say what it includes and excludes. In particular, logical
queue reservations do not include allocator overhead, temporary or FFI
copies, buffers owned by the application, socket/TLS buffers, caller-held
results or arbitrarily many unrelated native objects. Process-wide budgets and
thread caps require their own admission and release tests. No authentication,
TLS verification, packet validation, lifecycle or concurrency safety follows
merely from implementing the bridge.

## Verification before release

Use scripted tests and real TCP/TLS interoperability to cover fragmented and
pipelined input, backpressure, max-size announcements, inbox overflow during
ACK waits, EOF after queued bytes, normal read timeouts, partial writes,
in-flight accounting, late/duplicate completions, consumer disappearance,
blocked output, disconnect and drop during each phase, operation cancellation,
thread-admission exhaustion, and malformed input. Test the actual generated
Blood FFI on the supported compilers with one Blood thread driving both queues,
including a large transfer and failure recovery. Independently review the
state machine, memory accounting and shutdown races before any public release.
Passing tests are not proofs of bounded total memory or FFI safety.
