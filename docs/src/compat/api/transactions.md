# Transaction APIs

Per-API reference — see the [API support matrix](../api-matrix.md) for the generated version table.

These six keys are the [KIP-98](../kip/kip-98.md) transactional-producer
surface plus the [KIP-447](../kip/kip-447.md) (EOS v2) offset-commit path.
The machinery behind them — the slot-file state store that replaces
Apache's `__transaction_state` topic, the shared-volume marker queue that
replaces coordinator-to-leader RPCs, and the timeout reaper — is described
in [Transactions & idempotence](../../architecture/transactions.md)
(including the state diagram); this page sticks to the wire contracts.

Four facts are shared by everything below:

- **Routing.** The transaction coordinator for a `transactional.id` is a
  pure function: `hash(transactional.id)` into the sorted full broker
  set, with a deterministic fallback into the alive subset when the
  preferred broker is down (`pick_txn_coordinator`,
  `crates/kaas-broker/src/group_hash.rs`). Clients resolve it via
  `FindCoordinator` with `key_type = 1`
  (`crates/kaas-coordinator/src/manager.rs`); the coordinator-side
  handlers (keys 22, 24, 25, 26) re-check ownership and answer
  `NOT_COORDINATOR` (16) from any other broker. Dev mode owns every id.
- **State.** Per-`transactional.id` state lives in
  `/data/__cluster/txn_state/slot-N.json`, sharded
  `fnv1a32(transactional.id) % 50` — Apache's
  `transaction.state.log.num.partitions=50` default
  (`crates/kaas-coordinator/src/txn_state.rs`). Every mutation re-reads
  the slot file and writes back atomically (tmp + fsync + rename), so
  coordinator failover is just the new owner reading the same file — no
  log replay. `EndTxn` is two-phase, as in Apache: `prepare_end_txn`
  moves `Ongoing → Prepare{Commit,Abort}` **retaining** the partition
  and group lists (the durable record of which markers still owe a
  write), and `complete_end_txn` clears them only once every marker is
  durable.
- **Errors.** The store's failures map identically in every
  coordinator-side handler: unknown id or PID mismatch →
  `INVALID_PRODUCER_ID_MAPPING` (49); epoch mismatch → `PRODUCER_FENCED`
  (90, the txn-coordinator convention — the Produce path keeps
  `INVALID_PRODUCER_EPOCH` 47). A client that predates code 90 gets 47
  instead, as Apache's KIP-588 down-conversion does: InitProducerId below
  v4, and AddPartitionsToTxn, AddOffsetsToTxn and EndTxn below v2
  (gh #285). Transition already in flight, including a previous
  transaction whose markers aren't all on their partitions yet (gh #348) →
  `CONCURRENT_TRANSACTIONS` (51); store not yet wired at boot →
  `COORDINATOR_NOT_AVAILABLE` (15, retryable); empty `transactional.id`
  → `INVALID_REQUEST` (42); invalid transition → `INVALID_TXN_STATE`
  (48). Until gh #198 that last one went out as 50, Apache's
  `INVALID_TRANSACTION_TIMEOUT`, so Java clients raised
  `InvalidTxnTimeoutException`.
- **Reaper.** A per-broker task fires every 10 s (Apache's
  `transaction.abort.timed.out.transaction.cleanup.interval.ms` default)
  and transitions `Ongoing` entries past
  `ongoingSinceMs + transactionTimeoutMs` to **`PrepareAbort`** with an
  epoch bump, keeping the dispatch set — a timed-out transaction owes
  ABORT markers like any other. A marker-reconcile pass on the same
  tick places the outstanding markers and completes the transaction,
  which is when staged offsets are discarded
  (`bins/kaas/src/cluster.rs`,
  `crates/kaas-broker/src/txn_markers.rs`). Both sweeps are
  **ownership-gated** on the txn-coordinator hash — each broker walks
  only its own slots; dev mode (no coordinator) owns everything.

One cross-cutting note up front: this surface is ACL-gated the way
Apache 3.7 gates it. Every transactional handler checks `WRITE` on the
`TransactionalId` resource (denial → `TRANSACTIONAL_ID_AUTHORIZATION_FAILED`,
53) before coordinator routing is revealed; the offset-adjacent handlers
additionally check `READ` on the group (30) and — for `TxnOffsetCommit` —
`READ` per topic (29); `WriteTxnMarkers` requires `CLUSTER_ACTION` on the
Cluster resource (31). The one deliberate exception is the *idempotent*
`InitProducerId` path (empty `transactional.id`), which is not gated —
the Java client enables idempotence by default and Apache relaxed the
same gate in KIP-679; Produce's per-topic `WRITE` check is the
enforcement point. A Produce request that carries transactional batches
also needs `WRITE` on its `TransactionalId` (53), and a client-sent control
batch is `INVALID_RECORD` (87), so only the coordinator writes markers
(gh #294).

## InitProducerId

Allocates the `(producer id, producer epoch)` pair — the entry point for
both idempotent and transactional producers. The Java client enables
idempotence by default since Kafka 3.0, so every producer sends this at
startup.

**Versions**: v0–v4 (flexible from v2).

**Handling** — a null or empty `transactional.id` is the idempotent
path: any broker answers locally with a fresh PID from its persisted
block allocator (below) and epoch 0, no coordinator gate. A non-empty `transactional.id`
hits the coordinator gate, then the state store: the first call for an
id allocates a fresh PID at epoch 0; **every reconnect returns the same
PID with `epoch + 1`** — fencing is the monotonic epoch, the KIP-98
contract as amended by [KIP-360](../kip/kip-360.md). Epoch exhaustion at
`i16::MAX - 1` rotates to a fresh PID at epoch 0. The request's
`transaction_timeout_ms` is recorded on the entry as the reaper's
deadline input.

The v3+ `producer_id` / `producer_epoch` fields are validated as the
caller's claimed identity, as in Apache: a half-set pair is
`INVALID_REQUEST`; a claim that is neither the current epoch (bump) nor
the one it was just bumped from (retry, same answer) is
`PRODUCER_FENCED`. A rejoin that finds an `Ongoing` transaction aborts it
first — ABORT markers at a bumped epoch — and answers
`CONCURRENT_TRANSACTIONS`; one that finds `Prepare*` answers
`CONCURRENT_TRANSACTIONS` until the markers land. Details on the
[KIP-360](../kip/kip-360.md) page.

After every `epoch > 0` bump the handler fences the old session twice
over: an in-process walk advances the PID's epoch and clears its dedupe
window on every partition this broker leads, and the bump is appended to
this broker's outbound fence file
(`/data/__cluster/producer_fences/from-<broker>.json`) so peer brokers'
`FenceWatcher` applies it within its 2 s poll. During the boot window
before the store is wired, the handler degrades gracefully: fresh PID,
epoch 0, and a one-shot warning that the rejoin fence is disabled.

**Deviations from Apache 3.7**:

- The `transaction.max.timeout.ms` ceiling is fixed at Apache's default,
  900000 ms, and not configurable. A transactional InitProducerId whose
  timeout is outside `1..=900000` is refused with
  `INVALID_TRANSACTION_TIMEOUT` (50), as in Apache. Until the gh #198
  verification it was recorded as sent, and a timeout of 0 or below
  exempted the transaction from the timeout reaper.
- PID allocation is cluster-unique but by a different mechanism than
  Apache's. Apache allocates PID blocks through the quorum; kaas has no
  quorum, so it **partitions the PID space per broker**
  (`pid = (broker_id + 1) × 2⁴⁰ + local`) and persists each broker's
  block high-water to the shared volume **before** any PID in the
  block is handed out — a crash skips forward to a fresh block, never
  rewinds. No two brokers, and no two incarnations of one broker, can
  issue the same PID.

**Source**: `crates/kaas-broker/src/handlers/init_producer_id.rs`
(handler), `crates/kaas-codec/src/api/init_producer_id.rs` (codec),
`crates/kaas-coordinator/src/txn_state.rs` (store),
`crates/kaas-coordinator/src/fence_log.rs` +
`crates/kaas-broker/src/fence_watcher.rs` (cross-broker fence),
`crates/kaas-storage/src/idempotence.rs` (dedupe window it seeds).

**Verified by**: handler unit tests (same-PID/epoch-bump rejoin,
fence-log broadcast, empty-string id treated as non-transactional, and the
gh #201 set: `stale_claim_is_producer_fenced`,
`current_claim_bumps_and_its_retry_is_stable`,
`half_set_claim_is_invalid_request`,
`rejoin_mid_ongoing_aborts_it_and_answers_concurrent`);
`first_call_allocates_epoch_zero_rejoin_bumps`,
`epoch_overflow_rotates_to_fresh_pid`,
`epoch_exhaustion_rotates_one_short_of_max` and
`a_rejoin_mid_ongoing_prepares_an_abort_at_a_bumped_epoch` in
`crates/kaas-coordinator/src/txn_state.rs`; `bins/kaas/tests/eos_v2.rs`;
`scripts/kafka-txn-coordinator.sh` and `scripts/kafka-txn-timeout.sh`
(wire-surface probes — the Kafka 4.x CLI dropped
`--transactional-id` from the verifiable producer, so shell coverage is
ApiVersions plus on-PVC state checks).

## AddPartitionsToTxn

Declares the partitions a transaction will produce to, before the first
transactional batch lands there. The first successful `Add*` call is
what actually starts the transaction.

**Versions**: v0–v3 (flexible from v3).

A topic without `WRITE` answers `TOPIC_AUTHORIZATION_FAILED` (29), and a partition
that doesn't exist answers `UNKNOWN_TOPIC_OR_PARTITION` (3). The others in the
request answer `OPERATION_NOT_ATTEMPTED` (55), and nothing is added, as in Apache
(gh #314). EndTxn writes a marker to each recorded partition, so this also
keeps a transaction from creating one. A recorded partition whose topic has since
been deleted has nothing to mark and is skipped; one the assignment hasn't caught
up to stays prepared for the reconcile.

**Handling** — after the shared gates, the store unions the requested
`(topic, partition)` tuples into the entry's partition list. Validation
order matches Apache: missing entry → 49, PID mismatch → 49, epoch
mismatch → 90, `Prepare*` in flight → 51. `Prepare*` is what the previous
transaction is in until every partition's marker is acknowledged (gh
#348), so the handler first tries to finish it, and only answers 51 if it
can't yet. The Java producer retries that within 20 ms. From `Empty` or a
`Complete*` state the entry transitions to `Ongoing`, **stamps
`ongoingSinceMs`** — the timeout reaper's deadline clock — and takes the
next transaction number. Re-adding already-recorded
partitions with no state change is an idempotent no-op (no slot-file
rewrite). The v0–v3 response has no top-level error field, so a
top-level rejection (wrong coordinator, empty id, boot window) is
repeated on every requested partition; the Java client picks any one.

**Deviations from Apache 3.7**:

- Apache 3.7 additionally serves v4 — the KIP-890 phase-1 batched shape
  its brokers use for server-side verification. kaas stops at v3, which
  is the version client producers negotiate; nothing client-visible is
  missing. A partition leader verifies by reading the coordinator's slot
  file on the shared volume instead (see [KIP-890](../kip/kip-890.md)).
- None known otherwise; an invalid transition is unreachable here, bad
  states map to 49/90/51.

**Source**: `crates/kaas-broker/src/handlers/add_partitions_to_txn.rs`
(handler), `crates/kaas-codec/src/api/add_partitions_to_txn.rs` (codec),
`crates/kaas-coordinator/src/txn_state.rs` (`add_partitions`).

**Verified by**: handler unit tests (per-partition error fan-out, happy
path); `add_partitions_happy_path_then_idempotent`,
`add_partitions_unions_across_calls`, `epoch_mismatch_fences`, and
`add_partitions_concurrent_transition_rejected` in
`crates/kaas-coordinator/src/txn_state.rs`; `bins/kaas/tests/eos_v2.rs`;
`scripts/kafka-txn-coordinator.sh` (ApiVersions advertisement).

## AddOffsetsToTxn

Declares the consumer group whose offsets the transaction will commit —
what the Java client sends when `sendOffsetsToTransaction()` is called,
before the `TxnOffsetCommit` itself.

**Versions**: v0–v3 (flexible from v3).

**Handling** — after the shared gates, the store appends `group_id` to
the entry's group list (deduplicated; re-adding is a no-op). Exactly
like `AddPartitionsToTxn`, a call from `Empty` or `Complete*`
transitions the entry to `Ongoing` and stamps `ongoingSinceMs` — either
`Add*` API can open the transaction. The recorded group list is what
`EndTxn`'s offset hook later walks to commit or discard the pending
offsets staged by `TxnOffsetCommit`. The response is a single top-level
error code. An empty `group_id` is rejected with `INVALID_TXN_STATE` (48).

**Deviations from Apache 3.7**:

- The empty-`group_id` rejection is kaas's own; Apache authorizes `Read` on
  the group and adds it like any other.
- A group id too long for a file name (247 bytes after encoding) answers
  `INVALID_GROUP_ID` (24), as OffsetCommit does; Apache has no such limit. Its
  offsets could never be stored, and accepting it would leave a transaction
  that can't finish (gh #318).

**Source**: `crates/kaas-broker/src/handlers/add_offsets_to_txn.rs`
(handler), `crates/kaas-codec/src/api/add_offsets_to_txn.rs` (codec),
`crates/kaas-coordinator/src/txn_state.rs` (`add_offsets_to_txn`).

**Verified by**: handler unit tests (group recorded on happy path,
unknown producer → 49); `end_txn_happy_commit_clears_partitions_and_fires_hook`
in `crates/kaas-coordinator/src/txn_state.rs` (group list consumed by
the hook); `bins/kaas/tests/eos_v2.rs`;
`scripts/kafka-txn-coordinator.sh` (ApiVersions advertisement).

## EndTxn

Commits or aborts the transaction (`committed` boolean in the request).
This is where kaas diverges most visibly from Apache's internals while
keeping the client-visible contract.

**Versions**: v0–v3 (flexible from v3).

**Handling** — after the shared gates, the flow is **prepare →
dispatch → complete**, Apache's own shape. `prepare_end_txn` moves
`Ongoing → Prepare{Commit,Abort}`, deliberately retaining the
partition and group lists — the durable record of which markers still
owe a write. The offsets come first of all, right after the prepare:
the hook fires per recorded group (commit materialises the offsets
`TxnOffsetCommit` staged, abort discards them), so a failing offset write places
no markers (gh #318). That's safe because `Prepare*` already decided the direction.
The cost: while the write keeps failing, for instance on a full control-plane volume,
no marker lands, so `read_committed` consumers of those partitions wait on the LSO
until it heals.
A group this broker doesn't coordinate isn't written from here: its staged offsets
stay in its file, unsettled (gh #340). An abort whose discard can't be written fails
the same way as a commit, because offsets left staged would go out with the
producer's next commit.

Marker dispatch then splits by partition leader (from `assignment.json`
via the broker `Coordinator`): **self-led partitions** get the
COMMIT/ABORT control batch built and appended directly with `acks = -1`,
*before* any queue writes, so a coordinator crash mid-dispatch never
loses the local marker; **peer-led partitions** get one queue file per
target broker under
`/data/__cluster/marker_queue/to-<broker>/<pid>-<epoch>-t<n>.json`, where
`n` numbers the transaction. The peer's `MarkerWatcher` polls every 50 ms,
appends the marker, forwards it to the partition's current leader if the
partition moved before the peer read it (gh #316), and acknowledges it.
`EndTxn` answers 0 once every marker is appended or queued.

The transaction **completes** (`Prepare* → Complete*`, lists cleared,
`ongoingSinceMs` zeroed) only once every queued marker is acknowledged
and no live broker's inbox still holds a copy of the entry (gh #348). A
transaction whose partitions this broker leads completes inside `EndTxn`.
Otherwise the producer's next `AddPartitionsToTxn`, `AddOffsetsToTxn` or
`InitProducerId` finishes it, answering `CONCURRENT_TRANSACTIONS` (51)
while it can't yet, and the 10 s reconcile finishes it if the producer has
gone. A marker unacknowledged for 10 s is queued again for whichever
broker leads its partition then.

Any dispatch failure, or a commit's offset write failing, answers the
retriable `COORDINATOR_NOT_AVAILABLE` (15) and leaves the entry prepared.
A producer retry or the reconcile re-derives the identical dispatch set
and finishes the job. The reconcile also reaches a prepared transaction
with no partitions, such as an offsets-only one whose producer has gone.

A retried `EndTxn` in the matching `Complete*` state is answered
idempotently (error 0, no second marker); a direction mismatch or
`EndTxn` against `Empty` returns `INVALID_TXN_STATE` (48); an epoch
mismatch returns `PRODUCER_FENCED`.
A retry while the entry is prepared doesn't queue anything again once
the markers are out; one after a failed dispatch overwrites the same
queue files.

**Deviations from Apache 3.7**:

- **Peer markers travel a queue on the shared volume.** Apache's
  coordinator sends `WriteTxnMarkers` RPCs; kaas writes the queue file
  and the peer polls for it, so `read_committed` visibility (LSO advance)
  on peer-led partitions trails the `commitTransaction()` return by up to
  the 50 ms poll, plus one poll per forward if the partition moved. The
  transaction completes when the markers are on the partitions, as in
  Apache, so the producer's next transaction waits that long too.
- **Rolling upgrade.** A broker on a release before gh #348 doesn't
  acknowledge markers, so the coordinator counts its markers as placed
  once queued, as before, and doesn't wait for them.
- `CoordinatorEpoch` in emitted markers is always 0 (kaas tracks no txn
  coordinator epoch distinct from the assignment epoch); consumers do
  not act on the field.

**Source**: `crates/kaas-broker/src/handlers/end_txn.rs` (handler),
`crates/kaas-codec/src/api/end_txn.rs` (codec),
`crates/kaas-broker/src/control_batch.rs` (marker batch),
`crates/kaas-broker/src/txn_markers.rs` (`drive`: dispatch, acks and
completion, shared with the reconcile),
`crates/kaas-coordinator/src/txn_state.rs` (`prepare_end_txn` /
`complete_end_txn`),
`crates/kaas-coordinator/src/marker_queue.rs` +
`crates/kaas-broker/src/marker_watcher.rs` (cross-broker dispatch).

**Verified by**: handler unit tests (commit appends a marker and
advances the HWM, idempotent retry writes no second marker, epoch
mismatch → 90, `Empty` → invalid); `end_txn_idempotent_retry_returns_ok`
and `end_txn_against_empty_is_invalid` in
`crates/kaas-coordinator/src/txn_state.rs`; queue round-trip and
overwrite-on-retry tests in `crates/kaas-coordinator/src/marker_queue.rs`;
the forwarding tests in `crates/kaas-broker/src/txn_markers.rs` (a marker
queued for a partition's old leader reaches the new one, for commit and
abort, and one read before the first assignment load is kept) and the
claim tests in `crates/kaas-broker/src/marker_watcher.rs`; the gh #348
two-broker tests in `crates/kaas-broker/src/txn_markers.rs` (the next
transaction gets 51 until the peer has acknowledged the marker, then 0;
a marker found after its transaction completed is dropped; a peer that
doesn't ack isn't waited for; a live copy holds the transaction and a
dead broker's doesn't; an unacknowledged marker is queued again for the
new leader) and the ack tests in `crates/kaas-broker/src/marker_watcher.rs`;
`bins/kaas/tests/txn_two_brokers.rs` (two brokers sharing a cluster
directory, each on its real marker watcher, over TCP: back-to-back
transactions alternating commit and abort on the other broker's partition
keep their outcomes for a `read_committed` fetch, at the production poll and
with a slow peer; before gh #348 the committed transactions' records came
back aborted, or the reverse);
`bins/kaas/tests/eos_v2.rs` (commit path visible to `read_committed`,
abort path populates `AbortedTransactions[]`).

## WriteTxnMarkers

Apache's inter-broker API: the transaction coordinator tells each
partition leader to write COMMIT/ABORT control batches. kaas serves the
**receiver side** for wire compatibility — but no kaas broker ever sends
it; cross-broker markers travel the shared-volume queue instead (see
`EndTxn` above).

**Versions**: v0–v1 (flexible from v1).

**Handling** — for each marker in the request the handler builds a
control batch from `(producer_id, producer_epoch, transaction_result,
coordinator_epoch)` and, per partition: checks leadership against the
assignment (`NOT_LEADER_OR_FOLLOWER`, 6, if this broker doesn't lead
it), runs an idempotent `create_partition` safety net, and appends with
`acks = -1`. Append failures map to `UNKNOWN_SERVER_ERROR` (-1)
per partition. Dev mode (no `Coordinator`) treats every partition as
self-led. An external coordinator or test harness driving this API gets
exactly Apache's receiver behaviour.

**Deviations from Apache 3.7**:

- The sender side does not exist: kaas coordinators dispatch markers via
  `/data/__cluster/marker_queue/`, never via this RPC. Invisible to
  clients (the API is broker-internal in Apache), but relevant when
  tracing a cluster on the wire.
- `CLUSTER_ACTION` on the Cluster resource is required, as in Apache
  (denial → `CLUSTER_AUTHORIZATION_FAILED` (31) on every partition). No
  kaas component holds that ACL — coordinators dispatch via the marker
  queue — so under `simple` authorization this API is effectively
  broker-only unless you grant `ClusterAction` to a harness principal
  deliberately.

**Source**: `crates/kaas-broker/src/handlers/write_txn_markers.rs`
(handler), `crates/kaas-codec/src/api/write_txn_markers.rs` (codec),
`crates/kaas-broker/src/control_batch.rs` (marker batch).

**Verified by**: handler unit tests (per-partition append advances the
HWM, empty marker list → empty response). No shell script drives it —
the Apache CLI tools never send this API, and kaas brokers don't either;
the queue path it replaces is exercised end to end by
`bins/kaas/tests/eos_v2.rs` and the marker-queue tests.

## TxnOffsetCommit

The transactional counterpart of `OffsetCommit`: stages the consume-side
offsets of a consume-process-produce cycle so they become visible
only when the transaction commits — the [KIP-447](../kip/kip-447.md)
(EOS v2) contract.

**Versions**: v0–v3 (flexible from v3).

**Handling** — this handler runs on the **group** coordinator
(`hash(group.id)`), not the transaction coordinator; a broker that
doesn't coordinate the group answers `NOT_COORDINATOR` on every
partition, as does the boot window before the manager is wired. Offsets
are flattened to the same key shape `OffsetCommit` uses and staged in
the offset store's **pending layer keyed by `(group_id, producer_id)`**
— invisible to `OffsetFetch` until `EndTxn(commit)` fires
`commit_pending`; abort (or a reaper sweep) fires `discard_pending`.
They're written to the group's offset file before the answer, as Apache
appends them to `__consumer_offsets`, so a restart or a coordinator move
before `EndTxn` doesn't lose them (gh #317), and committing them moves them
to the committed offsets in the same file write. They used to be kept in
memory only: after a restart `EndTxn(commit)` answered 0 and committed the
transaction's records without its offsets, so an `exactly_once_v2`
application reprocessed its input and produced duplicates. A write that
fails answers `COORDINATOR_NOT_AVAILABLE` (15) on the staged partitions, and
one fenced by a newer coordinator `NOT_COORDINATOR` (16), as for
`OffsetCommit`; the producer retries both.

A topic or partition that doesn't exist answers `UNKNOWN_TOPIC_OR_PARTITION` (3)
for that partition and isn't staged, as in Apache (gh #320).

**Deviations from Apache 3.7**:

- A group id too long for a file name answers `INVALID_GROUP_ID` (24) on every
  partition and stages nothing, for the same reason as AddOffsetsToTxn (gh #318).
- `producer_epoch`, `generation_id`, and `member_id` are decoded but not
  validated. Apache fences zombies at this API with
  `INVALID_PRODUCER_EPOCH` / `ILLEGAL_GENERATION` /
  `UNKNOWN_MEMBER_ID`; kaas keys staging purely on
  `(group_id, producer_id)` (tracked as gh #341).
- **Cross-broker gap**: the `EndTxn` offset hook fires on the *txn*
  coordinator's local offset store. When `hash(transactional.id)` and
  `hash(group.id)` resolve to different brokers, the pending entry
  staged here is never materialised — the group replays from its last
  committed offset, which breaks exactly-once (duplicates, not loss)
  for that group. The entry stays in the group's file, and if the two
  coordinators later land on one broker, the producer's next commit there
  applies it along with its own offsets. Single-broker deployments and
  hash-coinciding cases are complete; cross-broker completion is an open
  follow-up (tracked as gh #340).

**Source**: `crates/kaas-broker/src/handlers/txn_offset_commit.rs`
(handler), `crates/kaas-codec/src/api/txn_offset_commit.rs` (codec),
`crates/kaas-coordinator/src/offset_store.rs` (pending layer),
`crates/kaas-coordinator/src/txn_state.rs` (`TxnOffsetHook` seam).

**Verified by**: handler unit tests (pending staged and invisible until
commit, `NOT_COORDINATOR` without a manager, a failed write answers 15,
`staged_offsets_outlive_the_broker`);
`pending_invisible_to_fetch_until_commit_pending`,
`discard_pending_drops_unmaterialised_offsets` and
`staged_offsets_outlive_the_store_that_staged_them` in
`crates/kaas-coordinator/src/offset_store.rs`;
`bins/kaas/tests/eos_v2.rs` (staged offsets across commit and abort, and
`staged_offsets_survive_a_restart_before_end_txn`);
`scripts/kafka-txn-coordinator.sh` (ApiVersions advertisement).
