# Foreign QoS 2: experimental crash-durability design

This design and test plan is **not a production release claim, a complete
storage specification, or assurance of MQTT conformance**. An opt-in
experimental durable API now exists; independent review and additional crash
validation remain necessary. The existing `ExperimentalQos2Session` remains
in-memory only, with unchanged APIs and retirement contract.

A private, Linux-only append-only journal experiment exists in
`foreign_qos2_journal.rs`; it is not wired to the session, not exposed to Blood,
and has no compaction. Journal paths must be absolute and their final
component must be a direct file, not a symbolic link. The deployment must
prevent concurrent path replacement (the preliminary symlink check is not a
race-resistant security boundary). First creation is exclusive and uses mode
0600 (subject to umask); owner read/write and no
group/world access are checked before writing. Recovery is a separate
open-existing operation that never creates a missing file. An incomplete first
creation fails closed. Under the exclusive lock, recovery validates the file,
syncs it and then syncs its parent directory before returning, so valid bytes
visible only in page cache are not merely assumed durable. The parent
directory must already be durably linked, under exclusive application control.
Creator locking can block. Recovery after an unclean exit or I/O error requires an
independent storage remediation/revalidation, explicitly asserted by its
caller; the assertion itself is not evidence that recovery is safe. Reading
cached bytes or syncing a newly opened descriptor does not repair Linux
writeback EIO. After fork, a child must close inherited journal descriptors:
they retain the shared open-file-description lock, and copied PID-fenced
journal state may not be used. The current PID test simulates a mismatch; it is
not an actual-fork test. These preliminary measures require independent review.
They do not provide durable MQTT recovery, application acknowledgement,
rollback protection or a production storage guarantee. A separate private
`foreign_qos2_durable_model.rs` reducer and
`foreign_qos2_durable_store.rs` adapter experiment with syncing typed
transitions and retaining delivery/outcome records until explicit model-level
acknowledgements. A private `foreign_qos2_durable_wire.rs` prototype drives a
restricted MQTT wire subset using caller-owned transport; none of these modules
is directly exposed to applications; the separate opt-in facade wraps the
prototype for Blood. Tests include scripted, native Blood and project-broker
process-restart cases, but do not establish power-loss safety,
complete interoperability or production crash durability. A read intent is
committed before foreign input is issued, and unresolved input after restart
requires explicit uncertainty handling. The wire prototype serializes writes
behind outstanding foreign reads; its bounded MQTT 3.1.1 excess-input staging
fences instead of dropping packets when full. MQTT 5 advertises a receive
maximum and a maximum packet size. Raw peer input and staged (not yet admitted)
frames are budgeted independently, so retained wire memory is bounded by twice
the 256 KiB frame limit while one full frame can always be assembled and one
full frame can wait for application acknowledgement. A retirement blocked by
journal backpressure can be retried but never detaches early. An MQTT 5
PUBLISH whose PUBREC was never observed is fenced on retirement and recovery
rather than retransmitted: a negative PUBREC the peer sent but this process
never read is indistinguishable from a lost successful one, MQTT 5 lets the
peer treat a retransmission as a new PUBLISH, and `Session Present` does not
prove a rejected exchange was retained. The exchange becomes an explicit
`UnknownEffect` with `may_have_been_sent`, its packet identifier stays
unavailable for the session, and only an application acknowledgement and reset
allow new work. A PUBREL after an observed PUBREC stays unambiguous and is
retransmitted. Input that can never be completed because the buffer is full is
fenced instead of waiting forever, including a truncated remaining-length
field. A retransmission of an exchange the driver still holds awaiting PUBREL is
validated against the held copy before staging: a match is deduplicated without
spending retention or staging capacity, and a mismatch is a protocol error, so
neither can block the acknowledgement that releases that exchange. After the
exchange is released, a reused packet identifier is treated as a new message
through the normal admission path, matching the reducer, which allocates a
fresh delivery identifier for it. The append-only
adapter reserves room for cleanup and offers a
validated read-only export for full legacy journals; it has no compaction and
will eventually backpressure new work. These measures remain under review.

## Objective and limits

Add a separate opt-in session with durable protocol state and explicit
application acknowledgement, without changing the existing session. The
foreign caller still owns networking, TLS and endpoint authentication. It must
fence, close and join old foreign I/O; after process death the deployment must
also ensure no surviving process, task, inherited descriptor or buffered write
can use the old transport. A storage lock does not prove socket quiescence. A
caller-supplied peer label does not authenticate a broker.

Application delivery is **at least once until application acknowledgement**:
a crash after delivery but before the acknowledgement is durably committed can
redeliver. If an acknowledgement commit fails or its return is lost, its
outcome is uncertain: after remediation the message may be present or already
acknowledged, depending on which bytes survived. Exactly-once external side
effects require the application to make its effect and acknowledgement part
of one atomic transaction, or to make the
effect idempotent using the stable delivery ID. An acknowledgement does not
undo an effect, prove broker behavior, or make unrelated application storage
transactional.

## Proposed persistence boundary

The new mode needs a single serialized state owner and an exclusive storage
owner for a session, held across recovery and all later I/O. No network write,
application admission, operation outcome, delivery, acknowledgement success,
or successful reset may be exposed before the corresponding state transition
is committed durably. In particular:

* Persist outbound admission and a stable operation ID before returning it.
  Before exposing a PUBLISH or PUBREL write, commit its attempt and replay
  order. Persist terminal outcomes until explicitly acknowledged or otherwise
  durably consumed under a specified application contract; do not silently
  remove an outcome because a transient event was polled.
* Persist an inbound PUBLISH and deduplication state before exposing PUBREC;
  persist receipt of PUBREL, a stable delivery ID, and the delivery contents
  before exposing either delivery or PUBCOMP. Keep unacknowledged deliveries
  across restart and ID reuse; persist explicit application acknowledgement
  before reporting it successful. Repeated polls must identify the same
  unacknowledged delivery, not create new ones.
* Commit CONNECT issuance before exposing its bytes. If a process stops after
  issuance but before a successful CONNACK is durably reconciled, the broker
  might have created a fresh session and lost the response. A later Session
  Present can refer to that fresh session. Fence unresolved exchanges and
  require explicit unknown-effect recovery/reset; never send old PUBREL on
  that basis. A failed, partial or unreported write is also ambiguous.
* Commit all other protocol transitions that affect retransmission, packet ID
  ownership, duplicate detection or externally visible outcomes before
  allowing the next dependent write. A completed disk record whose return was
  lost can represent an operation that did not actually run; its recovery
  semantics must therefore be conservative, never a false success.
* Storage I/O errors, corrupt or unrecognized state, and uncertain commit
  outcomes fence new I/O and prevent acknowledgement of success. Known
  capacity backpressure must occur before admission or output and leave enough
  reserved room for explicit cleanup. Do not recover by silently starting a
  new empty session. Explicit reset must preserve or return unresolved inbound
  and outbound effects.

Neither generation numbers, owner-bound I/O tickets, `Instant`, raw socket
handles, nor pointers are portable across a process restart. A restored session
needs freshly allocated process-local capabilities, stable persisted operation
and delivery IDs, and a validated mapping between them. MQTT packet IDs are
not application delivery IDs. Restore must validate all sizes, counts, stages,
IDs, ordering and protocol/version/identity invariants before accepting work.
Unknown schema versions and impossible states fail closed.

## Storage contract to implement and review

A candidate first implementation may restrict support to a documented local
filesystem and use exclusive operating-system locking plus durable atomic
commits. The contract must specify supported operating systems and filesystems,
file creation and directory synchronization, commit ordering, torn or partial
writes, fsync failures, power loss, lock lifetime and post-error behavior.
Storage must be bounded, including any log and temporary copy; a full store
must apply backpressure or fence, not drop unresolved data. Compaction must
preserve atomicity and cannot discard unacknowledged events. Paths and files
must be protected by the deploying application; advisory locks do not prevent
uncooperative writers or path replacement.

The durability guarantee is conditional on the storage stack truthfully
honoring its flush/atomicity contract. Recovery must reject observable
corruption, truncation and invalid records. No ordinary on-disk checksum or
sequence number can by itself detect replacement with an older valid snapshot;
rollback prevention needs a separate trusted monotonic anchor, or a documented
assumption that storage is not rolled back. Do not advertise rollback, malicious
modification, or total-memory protection without independently implementing and
verifying it. Payload confidentiality and secure deletion are separate concerns.

Session expiry is also not solved by persisting `Instant`: finite MQTT 5
expiry across process or machine restart needs a conservative policy with an
explicit trusted-time assumption, or must require unknown-effect recovery
rather than resuming. Session Present is necessary for replay but is not proof
of endpoint identity, exclusive client-ID ownership or absence of an
intervening unobserved CONNECT. MQTT 3.1.1 cannot use a successful PUBCOMP for
an unknown packet ID as proof that an old exchange survived session loss.

## Required validation before exposure

1. Deterministic fault injection at every durable-commit and external-output
   boundary, including commits that succeed but whose return is lost, torn
   writes, fsync failures, corrupt/oversized/version-mismatched state, store
   exhaustion and lock contention. Prove rejected/corrupt state never becomes
   an empty successful session. Exercise recovery and compaction repeatedly.
2. Restart at each outbound PUBLISH/PUBREC/PUBREL/PUBCOMP cut point and inbound
   PUBLISH/PUBREC/PUBREL/PUBCOMP cut point for both MQTT versions, including
   duplicate packets, packet-ID reuse, uncertain writes, delayed completions,
   session loss, expiry, fresh CONNACK loss followed by Session Present, and
   retained messages after session expiry. Assert ordering and unknown-effect
   reporting; do not infer delivery from an ambiguous ACK.
3. Restart before and after each application delivery and application ACK,
   including app-side effects committed before ACK. Verify stable delivery IDs,
   intentional redelivery, durable ACKs, resource bounds, and no loss of
   unacknowledged messages or operation outcomes.
4. Exercise a genuine Blood-owned socket and actual broker across process
   restarts, not merely a Rust mock or in-process object reconstruction. Also
   test clean lock release after process death, competing owners and the
   configured storage error cases. Verify generated bindings, package consumer,
   pinned compiler and supported host targets.
5. Independently review the model, serialization, storage ordering, FFI
   retirement assumptions, implementation, tests and documented limits before
   integration, release or production claims.
