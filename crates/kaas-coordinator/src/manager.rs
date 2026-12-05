//! Coordinator façade — the entry point handlers in `kaas-broker` call
//! into.
//!
//! One struct that wraps `OffsetStore`, the per-group state
//! machine map, and the hot-swappable `GroupAssignmentSource` /
//! `TxnAssignmentSource` traits. This Rust port keeps the same shape
//! and the same ownership boundaries — the source traits are
//! satisfied by `kaas-broker::Coordinator` in production (gh #92) and
//! by local stubs in tests.
//!
//! The Manager translates "do I own this group?" into a `bool` that
//! handlers map to `NOT_COORDINATOR` (16); methods that touch the
//! group state machine return either a concrete response shape or a
//! wire-level error code so the handler layer in `kaas-broker` only has
//! to glue the codec types in.

use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;

use crate::group::{
    error_codes, Group, GroupSnapshot, GroupState, HeartbeatRequest, JoinOutcome, JoinRequest,
    SyncOutcome, SyncRequest,
};
use crate::offset_store::{FetchSpec, OffsetStore};

/// Broker-id type: a string, the StatefulSet pod
/// name (`kaas-0`, `kaas-1`, …).
pub type BrokerId = String;

/// Resolve a broker ID → (node_id, host, port) triple for the
/// `FindCoordinator` response. Returns `None` if the broker is not
/// in the current cluster view.
pub trait BrokerLookup: Send + Sync + 'static {
    fn lookup(&self, broker_id: &str) -> Option<BrokerEndpoint>;
}

#[derive(Debug, Clone)]
pub struct BrokerEndpoint {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

/// Closure-backed `BrokerLookup` implementation. Useful for tests
/// and for the dev-mode bootstrap when there's exactly one broker.
pub struct FnLookup<F: Fn(&str) -> Option<BrokerEndpoint> + Send + Sync + 'static> {
    f: F,
}

impl<F: Fn(&str) -> Option<BrokerEndpoint> + Send + Sync + 'static> std::fmt::Debug
    for FnLookup<F>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FnLookup").finish_non_exhaustive()
    }
}

impl<F: Fn(&str) -> Option<BrokerEndpoint> + Send + Sync + 'static> FnLookup<F> {
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<F: Fn(&str) -> Option<BrokerEndpoint> + Send + Sync + 'static> BrokerLookup for FnLookup<F> {
    fn lookup(&self, broker_id: &str) -> Option<BrokerEndpoint> {
        (self.f)(broker_id)
    }
}

/// "Do I coordinate group G?" — answered by `kaas-broker::Coordinator`
/// (consults `assignment.json`) in production. gh #92 hot-swap shape
/// — the Manager holds the source behind an `RwLock` and swaps via
/// `set_group_assignment_source`.
pub trait GroupAssignmentSource: Send + Sync + 'static {
    fn owns_group(&self, group_id: &str) -> bool;
    fn group_coordinator(&self, group_id: &str) -> Option<BrokerId>;
    /// The assignment this source's answers are based on, as the
    /// gh #167 offset-file fence stamp. Default zero — dev/test stubs
    /// have a single writer and nothing to fence.
    fn assignment_fence(&self) -> crate::offset_store::FenceStamp {
        crate::offset_store::FenceStamp::default()
    }
}

/// EndTxn's offset step: materialise or discard what `TxnOffsetCommit` staged.
///
/// Only a group's coordinator writes its file. Elsewhere this forgets what it
/// cached for the group instead: a commit merges into the cache and rewrites the
/// whole file, so a stale coordinator's retry, once its assignment view had
/// caught up with the fence, would roll offsets back and erase others (gh #318).
/// The staged offsets stay in the file, but nothing settles them there: the
/// transaction's coordinator is the only broker that runs this (gh #340).
impl crate::txn_state::TxnOffsetHook for Manager {
    fn on_end_txn(&self, group_id: &str, producer_id: i64, commit: bool) -> std::io::Result<()> {
        if !self.is_coordinator(group_id) {
            if self.offsets.forget(group_id, producer_id) {
                tracing::warn!(
                    group_id,
                    producer_id,
                    "txn offset hook: group moved off this broker; its staged offsets are \
                     left in its file, unsettled"
                );
            }
            return Ok(());
        }
        let settled = if commit {
            self.offsets.commit_pending(group_id, producer_id)
        } else {
            self.offsets.discard_pending(group_id, producer_id)
        };
        settled.inspect_err(|err| {
            tracing::warn!(
                group_id, producer_id, commit, %err,
                "txn offset hook: staged offsets not settled; they stay staged and \
                 the transaction stays prepared"
            );
        })
    }
}

/// gh #91 sibling of [`GroupAssignmentSource`] used by
/// `FindCoordinator(key_type=transaction)`. The Phase 5 broker wires
/// `kaas-broker::Coordinator` into both seams; Phase 6 brings up the
/// `TxnStateStore` that consumes the `Manager::wire_txn_offset_hook`
/// callback (here as a no-op until the txn handler lands).
pub trait TxnAssignmentSource: Send + Sync + 'static {
    fn owns_txn(&self, transactional_id: &str) -> bool;
    fn txn_coordinator(&self, transactional_id: &str) -> Option<BrokerId>;
}

/// Bootstrap `GroupAssignmentSource` — always reports ownership
/// (`true`) and self as coordinator. Wired at startup before the
/// real `kaas-broker::Coordinator` is up; `cluster_runtime` (Phase 5
/// §G) hot-swaps in the real source via
/// `Manager::set_group_assignment_source`.
#[derive(Debug)]
pub struct LocalGroupSource {
    pub self_id: BrokerId,
}

impl LocalGroupSource {
    pub fn new(self_id: impl Into<BrokerId>) -> Arc<Self> {
        Arc::new(Self {
            self_id: self_id.into(),
        })
    }
}

impl GroupAssignmentSource for LocalGroupSource {
    fn owns_group(&self, _group_id: &str) -> bool {
        true
    }
    fn group_coordinator(&self, _group_id: &str) -> Option<BrokerId> {
        Some(self.self_id.clone())
    }
}

/// Bootstrap `TxnAssignmentSource` — same shape as
/// [`LocalGroupSource`] for the Phase 6 txn handlers.
#[derive(Debug)]
pub struct LocalTxnSource {
    pub self_id: BrokerId,
}

impl LocalTxnSource {
    pub fn new(self_id: impl Into<BrokerId>) -> Arc<Self> {
        Arc::new(Self {
            self_id: self_id.into(),
        })
    }
}

impl TxnAssignmentSource for LocalTxnSource {
    fn owns_txn(&self, _txn_id: &str) -> bool {
        true
    }
    fn txn_coordinator(&self, _txn_id: &str) -> Option<BrokerId> {
        Some(self.self_id.clone())
    }
}

/// Per-broker coordinator state. Carries every consumer-group that
/// this broker owns under the current assignment + the offset store
/// behind the `__consumer_offsets/` directory.
pub struct Manager {
    pub broker_id: BrokerId,
    pub offsets: Arc<OffsetStore>,
    group_source: RwLock<Arc<dyn GroupAssignmentSource>>,
    txn_source: RwLock<Option<Arc<dyn TxnAssignmentSource>>>,
    lookup_broker: Arc<dyn BrokerLookup>,
    groups: DashMap<String, Arc<Group>>,
}

impl std::fmt::Debug for Manager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Manager")
            .field("broker_id", &self.broker_id)
            .field("groups", &self.groups.len())
            .finish()
    }
}

impl Manager {
    pub fn new(
        broker_id: impl Into<BrokerId>,
        offsets: Arc<OffsetStore>,
        lookup_broker: Arc<dyn BrokerLookup>,
        initial_group_source: Arc<dyn GroupAssignmentSource>,
    ) -> Arc<Self> {
        Arc::new(Self {
            broker_id: broker_id.into(),
            offsets,
            group_source: RwLock::new(initial_group_source),
            txn_source: RwLock::new(None),
            lookup_broker,
            groups: DashMap::new(),
        })
    }

    /// Atomically replace the group-assignment source. Called once
    /// from `bins/kaas/main.rs` after `kaas-broker::Coordinator`
    /// boots (gh #92 hot-swap).
    pub fn set_group_assignment_source(&self, src: Arc<dyn GroupAssignmentSource>) {
        // gh #167: the offset store's write fence follows the same
        // source, so every group-file write is stamped with the
        // assignment it was made under.
        let fence_src = src.clone();
        self.offsets
            .set_fence_source(move || fence_src.assignment_fence());
        *self.group_source.write() = src;
    }

    /// Atomically replace the txn-assignment source (Phase 6 wires
    /// the real txn store here; the Phase 5 path keeps `None`).
    pub fn set_txn_assignment_source(&self, src: Arc<dyn TxnAssignmentSource>) {
        *self.txn_source.write() = Some(src);
    }

    /// Does this broker coordinate `group_id` under the current
    /// assignment?
    pub fn is_coordinator(&self, group_id: &str) -> bool {
        self.group_source.read().owns_group(group_id)
    }

    /// IDs of every group this broker is currently the coordinator
    /// for. Order unspecified. Used by the heartbeat path to
    /// populate `BrokerStatus.active_groups` for the controller's
    /// assignment loop.
    pub fn local_groups(&self) -> Vec<String> {
        self.groups
            .iter()
            .filter(|kv| self.is_coordinator(kv.key()))
            .map(|kv| kv.key().clone())
            .collect()
    }

    /// Every group materialised in memory here, coordinated by this
    /// broker or not. Order unspecified.
    ///
    /// [`Self::local_groups`] answers "what should I report upstream";
    /// this answers "what am I holding". `GroupTakeoverDriver`'s
    /// orphan sweep needs the second question: a group this broker no
    /// longer coordinates is exactly the one to drop, and filtering by
    /// [`Self::is_coordinator`] first hides it from the sweep.
    pub fn resident_groups(&self) -> Vec<String> {
        self.groups.iter().map(|kv| kv.key().clone()).collect()
    }

    /// Drop in-memory state for a group. Called by
    /// `GroupTakeoverDriver` when the cluster controller reassigns
    /// the group to another broker. Pending offset commits remain
    /// on disk for the new coordinator to load.
    pub fn relinquish_group(&self, group_id: &str) {
        if let Some((_, g)) = self.groups.remove(group_id) {
            g.shutdown();
        }
    }

    /// Materialise `group_id` if this broker coordinates it, reading its offsets
    /// when it is cold. That is file I/O behind the group's write lock, so a
    /// handler runs this off the scheduler workers before [`Self::join_group`]
    /// (gh #328).
    pub fn ensure_group(&self, group_id: &str) {
        if self.is_coordinator(group_id) {
            self.get_or_create(group_id);
        }
    }

    fn get_or_create(&self, group_id: &str) -> Arc<Group> {
        if let Some(g) = self.groups.get(group_id) {
            return g.clone();
        }
        let g = Group::new(group_id);
        // Insert-then-load. A racy second caller may have inserted
        // their own Arc<Group> already — fall back to it.
        match self.groups.entry(group_id.to_owned()) {
            dashmap::mapref::entry::Entry::Occupied(o) => o.get().clone(),
            dashmap::mapref::entry::Entry::Vacant(v) => {
                v.insert(g.clone());
                let _ = self.offsets.load(group_id);
                g
            }
        }
    }

    // --- find_coordinator ---------------------------------------------

    /// Resolve one `(key, key_type)` pair into the
    /// `(node_id, host, port, error_code)` tuple
    /// [`crate::group::error_codes`] uses. `key_type` is `0` for
    /// group and `1` for transaction; anything else is
    /// `INVALID_REQUEST` (42).
    pub fn find_coordinator(&self, key: &str, key_type: i8) -> CoordinatorResolution {
        const COORD_NOT_AVAILABLE: i16 = 15;
        const INVALID_REQUEST: i16 = 42;
        let resolved = match key_type {
            0 => self.group_source.read().group_coordinator(key),
            1 => match self.txn_source.read().as_ref() {
                None => {
                    return CoordinatorResolution {
                        node_id: 0,
                        host: String::new(),
                        port: 0,
                        error_code: COORD_NOT_AVAILABLE,
                    };
                }
                Some(s) => s.txn_coordinator(key),
            },
            _ => {
                return CoordinatorResolution {
                    node_id: 0,
                    host: String::new(),
                    port: 0,
                    error_code: INVALID_REQUEST,
                };
            }
        };
        match resolved.and_then(|id| self.lookup_broker.lookup(&id)) {
            Some(ep) => CoordinatorResolution {
                node_id: ep.node_id,
                host: ep.host,
                port: ep.port,
                error_code: 0,
            },
            None => CoordinatorResolution {
                node_id: 0,
                host: String::new(),
                port: 0,
                error_code: COORD_NOT_AVAILABLE,
            },
        }
    }

    // --- group state machine entry points --------------------------------

    pub async fn join_group(&self, group_id: &str, req: JoinRequest) -> JoinOutcome {
        if !self.is_coordinator(group_id) {
            return JoinOutcome {
                error_code: 16, // NOT_COORDINATOR
                generation_id: -1,
                leader: String::new(),
                member_id: req.member_id,
                protocol_type: String::new(),
                protocol_name: String::new(),
                members: Vec::new(),
            };
        }
        let g = self.get_or_create(group_id);
        g.join(req).await
    }

    pub async fn sync_group(&self, group_id: &str, req: SyncRequest) -> SyncOutcome {
        if !self.is_coordinator(group_id) {
            return SyncOutcome {
                error_code: 16,
                ..SyncOutcome::default()
            };
        }
        let g = match self.groups.get(group_id) {
            Some(g) => g.clone(),
            None => {
                return SyncOutcome {
                    error_code: error_codes::UNKNOWN_MEMBER_ID,
                    ..SyncOutcome::default()
                };
            }
        };
        g.sync(req).await
    }

    pub fn heartbeat(&self, group_id: &str, req: HeartbeatRequest) -> i16 {
        if !self.is_coordinator(group_id) {
            return 16;
        }
        match self.groups.get(group_id) {
            Some(g) => g.heartbeat(req),
            None => error_codes::UNKNOWN_MEMBER_ID,
        }
    }

    pub fn leave_group(&self, group_id: &str, member_ids: &[String]) -> LeaveOutcome {
        if !self.is_coordinator(group_id) {
            return LeaveOutcome {
                group_error: 16,
                members: Vec::new(),
            };
        }
        let g = match self.groups.get(group_id) {
            Some(g) => g.clone(),
            None => {
                return LeaveOutcome {
                    group_error: 0,
                    members: Vec::new(),
                };
            }
        };
        LeaveOutcome {
            group_error: 0,
            members: g.leave(member_ids),
        }
    }

    // --- offsets ------------------------------------------------------

    /// Persist committed offsets for a group. The handler does the
    /// codec → `(key, value)` translation; this method writes them
    /// through to the store and answers the group-level error code. The
    /// `metadata` map is keyed identically to `offsets` — empty strings
    /// map to the wire null sentinel.
    pub fn offset_commit(
        &self,
        group_id: &str,
        offsets: HashMap<String, i64>,
        metadata: HashMap<String, String>,
    ) -> i16 {
        if !self.is_coordinator(group_id) {
            return 16;
        }
        let res = self
            .offsets
            .commit_with_metadata(group_id, offsets, metadata);
        offset_write_code(group_id, "offset commit", res)
    }

    /// Stage a transaction's offsets (`TxnOffsetCommit`, key 28), invisible
    /// until `EndTxn` commits them. They are in the group's file once this
    /// answers 0, so a restart in between doesn't lose them (gh #317). The
    /// codes are [`Self::offset_commit`]'s.
    pub fn txn_offset_commit(
        &self,
        group_id: &str,
        producer_id: i64,
        offsets: HashMap<String, i64>,
        metadata: HashMap<String, String>,
    ) -> i16 {
        if !self.is_coordinator(group_id) {
            return 16;
        }
        let res =
            self.offsets
                .store_pending_with_metadata(group_id, producer_id, offsets, metadata);
        offset_write_code(group_id, "txn offset commit", res)
    }

    /// `COORDINATOR_LOAD_IN_PROGRESS` (14) if this broker coordinates the group
    /// but can't read its offsets, which is retriable. A caller must check this
    /// before reading "no offsets" as true (gh #326): a consumer told -1 resets
    /// per `auto.offset.reset` and skips or re-reads data whose offset is still
    /// there, and DeleteGroups would answer that the group doesn't exist.
    pub fn group_load_error(&self, group_id: &str) -> Option<i16> {
        const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
        if !self.is_coordinator(group_id) {
            return None;
        }
        let err = self.offsets.check_readable(group_id).err()?;
        tracing::warn!(group = group_id, %err, "offsets: could not load group file");
        Some(COORDINATOR_LOAD_IN_PROGRESS)
    }

    /// Per-(topic, partitions) committed offsets + metadata for a
    /// group. Returns both maps; the handler joins them by
    /// `offset_key`. `None` ↔ "broker not coordinator" so the
    /// handler returns the per-partition `NOT_COORDINATOR` error.
    pub fn offset_fetch(
        &self,
        group_id: &str,
        specs: &[FetchSpec],
    ) -> Option<(HashMap<String, i64>, HashMap<String, String>)> {
        if !self.is_coordinator(group_id) {
            return None;
        }
        Some((
            self.offsets.fetch(group_id, specs),
            self.offsets.fetch_metadata(group_id, specs),
        ))
    }

    /// Every committed offset + metadata for a group: OffsetFetch with
    /// a null topic list. `None` ↔ "broker not coordinator".
    pub fn offset_fetch_all(
        &self,
        group_id: &str,
    ) -> Option<(HashMap<String, i64>, HashMap<String, String>)> {
        if !self.is_coordinator(group_id) {
            return None;
        }
        Some(self.offsets.fetch_all(group_id))
    }

    /// Drop a group's offsets + state. Returns the group-level error
    /// code per Apache's contract: `0` (success), `16`
    /// (NOT_COORDINATOR), `67` (NON_EMPTY_GROUP — Stable /
    /// PreparingRebalance / CompletingRebalance), `69`
    /// (GROUP_ID_NOT_FOUND).
    pub fn delete_group(&self, group_id: &str) -> i16 {
        const NON_EMPTY_GROUP: i16 = 67;
        const GROUP_ID_NOT_FOUND: i16 = 69;
        if !self.is_coordinator(group_id) {
            return 16;
        }
        if let Some(code) = self.group_load_error(group_id) {
            return code;
        }
        let has_state = self.groups.contains_key(group_id);
        let has_disk = self.offsets.has_offsets(group_id);
        if !has_state && !has_disk {
            return GROUP_ID_NOT_FOUND;
        }
        if let Some(g) = self.groups.get(group_id) {
            match g.state() {
                GroupState::Empty | GroupState::Dead => {}
                _ => return NON_EMPTY_GROUP,
            }
        }
        // Disk, then in-memory state. A delete that didn't land isn't acked
        // (gh #318): the file would bring the offsets back after a restart, and
        // answering 0 told the client they were gone. COORDINATOR_NOT_AVAILABLE
        // is retriable, and the group is as it was for the retry.
        if let Err(err) = self.offsets.delete(group_id) {
            tracing::warn!(group = group_id, %err, "group delete failed");
            return 15;
        }
        if let Some((_, g)) = self.groups.remove(group_id) {
            g.shutdown();
        }
        0
    }

    /// Per-(topic, partitions) offset deletion (gh #100 — OffsetDelete
    /// key 47). Returns `(group_error, key→removed bool)`.
    pub fn delete_offsets(&self, group_id: &str, keys: &[String]) -> (i16, HashMap<String, bool>) {
        if !self.is_coordinator(group_id) {
            return (16, HashMap::new());
        }
        match self.offsets.delete_partitions(group_id, keys) {
            Ok(removed) => (0, removed),
            // gh #318: this used to read as "no such offset" (3) per partition.
            Err(e)
                if e.get_ref()
                    .is_some_and(|inner| inner.is::<crate::offset_store::FencedOffsetWrite>()) =>
            {
                (16, HashMap::new())
            }
            Err(err) => {
                tracing::warn!(group = group_id, %err, "offset delete failed");
                (15, HashMap::new())
            }
        }
    }

    /// Drop every committed offset for `topic` from the groups this
    /// broker coordinates (gh #240). Returns the number of
    /// `(topic, partition)` entries removed, and the group IDs whose
    /// files could not be rewritten.
    ///
    /// Two things this deliberately does:
    ///
    /// - **Filters by coordinator ownership.** A topic-delete event
    ///   lands on *every* broker's topic watch, so an unfiltered purge
    ///   would have N brokers read-modify-writing the same group file
    ///   on the shared volume. A group's file has exactly one writer:
    ///   its coordinator (NFS substrate rule 3).
    /// - **Unions in the on-disk groups.** `self.groups` holds only the
    ///   groups this broker has materialised; a coordinated group that
    ///   nobody has touched yet still has a file, and `load` would
    ///   bring its stale entries straight back.
    pub fn purge_topic_offsets(&self, topic: &str) -> (usize, Vec<String>) {
        let mut ids = self.offsets.group_ids_on_disk();
        ids.extend(self.groups.iter().map(|kv| kv.key().clone()));
        ids.sort();
        ids.dedup();

        let mut removed = 0;
        let mut failed = Vec::new();
        for gid in ids {
            if !self.is_coordinator(&gid) {
                continue;
            }
            match self.offsets.purge_topic(&gid, topic) {
                Ok(n) => removed += n,
                Err(_) => failed.push(gid),
            }
        }
        (removed, failed)
    }

    /// Snapshot every group this broker coordinates. Used by
    /// `ListGroups` (key 16) — handler filters by `states_filter`
    /// after.
    pub fn list_groups(&self) -> Vec<GroupSnapshot> {
        self.groups
            .iter()
            .filter(|kv| self.is_coordinator(kv.key()))
            .map(|kv| kv.value().describe())
            .collect()
    }

    /// Snapshot the listed groups in `ids`. Groups not coordinated
    /// here surface as `None` so the handler can encode
    /// `NOT_COORDINATOR`. A coordinated group that isn't in memory is
    /// `Empty` if it has committed offsets on disk, and otherwise doesn't
    /// exist: `Dead`, with no error, as in Apache's `handleDescribeGroup`
    /// (gh #304). `kafka-consumer-groups.sh` reads that as "does not
    /// exist".
    pub fn describe_groups(&self, ids: &[String]) -> Vec<Option<GroupSnapshot>> {
        ids.iter()
            .map(|id| {
                if !self.is_coordinator(id) {
                    return None;
                }
                Some(match self.groups.get(id) {
                    Some(g) => g.describe(),
                    None => GroupSnapshot {
                        id: id.clone(),
                        state: if self.offsets.has_offsets(id) {
                            "Empty"
                        } else {
                            "Dead"
                        },
                        protocol_type: String::new(),
                        protocol_name: String::new(),
                        generation_id: 0,
                        members: Vec::new(),
                    },
                })
            })
            .collect()
    }
}

/// `FindCoordinator` result — translates 1:1 to the codec response
/// shape in `kaas-codec::api::find_coordinator`. The handler picks
/// either the v0..=v3 single-coordinator form or the v4+ array
/// based on the request shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoordinatorResolution {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub error_code: i16,
}

/// The group-level code for an offset write: committed or staged.
fn offset_write_code(group_id: &str, what: &str, res: std::io::Result<()>) -> i16 {
    match res {
        Ok(()) => 0,
        // gh #167: a fenced write means our assignment view is
        // stale and another broker coordinates this group now —
        // exactly what NOT_COORDINATOR tells the client, which
        // then re-runs FindCoordinator instead of retrying here.
        Err(e)
            if e.get_ref()
                .is_some_and(|inner| inner.is::<crate::offset_store::FencedOffsetWrite>()) =>
        {
            16
        }
        Err(e)
            if e.get_ref()
                .is_some_and(|inner| inner.is::<crate::offset_store::GroupIdTooLong>()) =>
        {
            24 // INVALID_GROUP_ID
        }
        // A write that failed mustn't be acked: the client would treat the
        // offset as committed, and after a restart it reads as never
        // committed. COORDINATOR_NOT_AVAILABLE is retriable (gh #314
        // verification; this used to answer 0 for ENOSPC or EIO).
        Err(e) => {
            tracing::warn!(group = group_id, error = %e, "{what} write failed");
            15
        }
    }
}

/// `LeaveGroup` result — `group_error` is the top-level error,
/// `members` is per-member `(member_id, error_code)`.
#[derive(Debug, Clone)]
pub struct LeaveOutcome {
    pub group_error: i16,
    pub members: Vec<(String, i16)>,
}

/// Compatibility re-export so handler code can build offset_key
/// strings from `(topic, partition)` without a deep import path.
pub use crate::offset_store::offset_key as build_offset_key;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::group::{JoinRequest, ProtocolMetadata};
    use crate::offset_store::offset_key;
    use bytes::Bytes;
    use std::time::Duration;

    fn lookup_self(self_id: &str, port: i32) -> Arc<dyn BrokerLookup> {
        let id = self_id.to_owned();
        Arc::new(FnLookup::new(move |req| {
            if req == id {
                Some(BrokerEndpoint {
                    node_id: 0,
                    host: format!("{id}.example.com"),
                    port,
                })
            } else {
                None
            }
        }))
    }

    fn manager(dir: &std::path::Path) -> Arc<Manager> {
        let offsets = Arc::new(OffsetStore::new(dir));
        Manager::new(
            "kaas-0",
            offsets,
            lookup_self("kaas-0", 9092),
            LocalGroupSource::new("kaas-0"),
        )
    }

    fn join_req(client_id: &str, protocol: &str) -> JoinRequest {
        JoinRequest {
            member_id: String::new(),
            group_instance_id: None,
            session_timeout_ms: 30_000,
            rebalance_timeout_ms: 30_000,
            protocol_type: "consumer".to_owned(),
            protocols: vec![ProtocolMetadata {
                name: protocol.to_owned(),
                metadata: Bytes::from_static(b"meta"),
            }],
            version: 9,
            client_id: client_id.to_owned(),
            client_host: "/127.0.0.1".to_owned(),
        }
    }

    #[test]
    fn find_coordinator_resolves_self() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let r = m.find_coordinator("g1", 0);
        assert_eq!(r.error_code, 0);
        assert_eq!(r.host, "kaas-0.example.com");
        assert_eq!(r.port, 9092);
    }

    #[test]
    fn find_coordinator_unknown_key_type_is_invalid_request() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let r = m.find_coordinator("g1", 7);
        assert_eq!(r.error_code, 42); // INVALID_REQUEST
    }

    #[test]
    fn find_coordinator_txn_with_no_source_is_unavailable() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let r = m.find_coordinator("tx1", 1);
        assert_eq!(r.error_code, 15); // COORDINATOR_NOT_AVAILABLE
    }

    #[test]
    fn find_coordinator_txn_with_source_resolves() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        m.set_txn_assignment_source(LocalTxnSource::new("kaas-0"));
        let r = m.find_coordinator("tx1", 1);
        assert_eq!(r.error_code, 0);
        assert_eq!(r.host, "kaas-0.example.com");
    }

    /// gh #240: the topic-delete event lands on every broker, so the
    /// purge must touch only the groups this broker coordinates —
    /// otherwise N brokers read-modify-write the same file on the
    /// shared volume.
    #[test]
    fn purge_topic_offsets_skips_groups_this_broker_does_not_coordinate() {
        struct OwnsOnlyMine;
        impl GroupAssignmentSource for OwnsOnlyMine {
            fn owns_group(&self, group_id: &str) -> bool {
                group_id == "mine"
            }
            fn group_coordinator(&self, _group_id: &str) -> Option<BrokerId> {
                Some("kaas-0".to_owned())
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        // Both groups have a file; neither is materialised in memory.
        for g in ["mine", "theirs"] {
            let mut o = HashMap::new();
            o.insert(offset_key("gone", 0), 51_607);
            o.insert(offset_key("stays", 0), 7);
            m.offsets.commit(g, o).unwrap();
        }
        m.set_group_assignment_source(Arc::new(OwnsOnlyMine));

        let (removed, failed) = m.purge_topic_offsets("gone");
        assert_eq!(removed, 1, "purged {removed} entries");
        assert!(failed.is_empty());

        let fresh = OffsetStore::new(tmp.path());
        for (g, want) in [("mine", -1), ("theirs", 51_607)] {
            fresh.load(g).unwrap();
            let got = fresh.fetch(
                g,
                &[FetchSpec {
                    topic: "gone".to_owned(),
                    partitions: vec![0],
                }],
            );
            assert_eq!(got.get("gone/0"), Some(&want), "group {g}");
        }
    }

    #[test]
    fn not_coordinator_on_offset_commit_when_source_says_no() {
        struct DenyAll;
        impl GroupAssignmentSource for DenyAll {
            fn owns_group(&self, _group_id: &str) -> bool {
                false
            }
            fn group_coordinator(&self, _group_id: &str) -> Option<BrokerId> {
                None
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        m.set_group_assignment_source(Arc::new(DenyAll));
        let mut offsets = HashMap::new();
        offsets.insert(offset_key("t1", 0), 42);
        assert_eq!(m.offset_commit("g1", offsets, HashMap::new()), 16);
        assert_eq!(
            m.heartbeat(
                "g1",
                HeartbeatRequest {
                    member_id: "m".into(),
                    generation_id: 0,
                    group_instance_id: None,
                }
            ),
            16
        );
    }

    #[tokio::test(start_paused = true)]
    async fn join_then_sync_then_offset_commit_then_fetch_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let m2 = m.clone();
        let join =
            tokio::spawn(async move { m2.join_group("g1", join_req("consumer-1", "range")).await });
        tokio::time::sleep(Duration::from_millis(
            crate::group::INITIAL_REBALANCE_DELAY_MS + 100,
        ))
        .await;
        let j = join.await.unwrap();
        assert_eq!(j.error_code, 0);

        // Leader supplies one assignment for itself.
        let sync = SyncRequest {
            member_id: j.member_id.clone(),
            generation_id: j.generation_id,
            assignments: vec![crate::group::SyncAssignment {
                member_id: j.member_id.clone(),
                assignment: Bytes::from_static(b"\xde\xad"),
            }],
            ..SyncRequest::default()
        };
        let s = m.sync_group("g1", sync).await;
        assert_eq!(s.error_code, 0);
        assert_eq!(s.assignment.as_ref(), b"\xde\xad");

        // Commit one offset, fetch it back.
        let mut offsets = HashMap::new();
        offsets.insert(offset_key("t1", 0), 42);
        assert_eq!(m.offset_commit("g1", offsets, HashMap::new()), 0);
        let (got_offsets, _) = m
            .offset_fetch(
                "g1",
                &[FetchSpec {
                    topic: "t1".into(),
                    partitions: vec![0],
                }],
            )
            .unwrap();
        assert_eq!(got_offsets.get("t1/0"), Some(&42));

        // local_groups reflects the active group.
        assert_eq!(m.local_groups(), vec!["g1".to_owned()]);
    }

    #[tokio::test(start_paused = true)]
    async fn delete_group_non_empty_when_state_is_stable() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let m2 = m.clone();
        let join = tokio::spawn(async move { m2.join_group("g1", join_req("c1", "range")).await });
        tokio::time::sleep(Duration::from_millis(
            crate::group::INITIAL_REBALANCE_DELAY_MS + 100,
        ))
        .await;
        let j = join.await.unwrap();
        let _ = m
            .sync_group(
                "g1",
                SyncRequest {
                    member_id: j.member_id.clone(),
                    generation_id: j.generation_id,
                    assignments: vec![crate::group::SyncAssignment {
                        member_id: j.member_id.clone(),
                        assignment: Bytes::new(),
                    }],
                    ..SyncRequest::default()
                },
            )
            .await;
        // Group is Stable — delete must fail with NON_EMPTY_GROUP.
        assert_eq!(m.delete_group("g1"), 67);
        // After all members leave, delete succeeds.
        let _ = m.leave_group("g1", &[j.member_id]);
        assert_eq!(m.delete_group("g1"), 0);
    }

    #[test]
    fn delete_group_unknown_returns_group_id_not_found() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        assert_eq!(m.delete_group("never-existed"), 69);
    }

    /// A group idle since this broker became its coordinator exists
    /// only as its offsets file. It was answered GROUP_ID_NOT_FOUND and
    /// kept its file, because the existence check read the cache alone.
    #[test]
    fn delete_group_reaches_a_group_never_materialised_here() {
        let tmp = tempfile::tempdir().unwrap();
        let mut offsets = HashMap::new();
        offsets.insert(crate::offset_key("t", 0), 5);
        OffsetStore::new(tmp.path())
            .commit("idle", offsets)
            .unwrap();

        let m = manager(tmp.path());
        assert_eq!(m.delete_group("idle"), 0);
        assert!(OffsetStore::new(tmp.path()).group_ids_on_disk().is_empty());
    }

    /// gh #304: a group that exists nowhere is Apache's `Dead`, and stays
    /// that way when asked again. One known only through committed offsets
    /// on disk (idle since this broker became its coordinator) is `Empty`.
    #[test]
    fn an_unknown_group_is_dead_and_one_with_offsets_is_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let state = |m: &Manager, id: &str| {
            m.describe_groups(&[id.to_owned()])
                .pop()
                .flatten()
                .unwrap()
                .state
        };
        assert_eq!(state(&m, "nobody"), "Dead");
        assert_eq!(state(&m, "nobody"), "Dead");

        m.offsets
            .commit("idle", HashMap::from([(offset_key("t", 0), 7)]))
            .unwrap();
        assert_eq!(state(&m, "idle"), "Empty");
        // Off disk alone, as a fresh coordinator sees it.
        let fresh = manager(tmp.path());
        assert_eq!(state(&fresh, "idle"), "Empty");
        assert_eq!(state(&fresh, "nobody"), "Dead");
    }

    /// gh #314 verification: a commit that didn't reach the disk isn't acked.
    /// A write failure is retriable (15), and a group id too long for a file
    /// name is refused (24); both used to answer 0. An ordinary long id works.
    #[test]
    fn a_failed_offset_write_is_not_acked() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let commit = |m: &Manager, id: &str| {
            m.offset_commit(id, HashMap::from([(offset_key("t", 0), 7)]), HashMap::new())
        };
        assert_eq!(commit(&m, "g"), 0);
        // ".json" and ".tmp" must fit in a 255-byte file name.
        assert_eq!(commit(&m, &"a".repeat(246)), 0);
        assert_eq!(commit(&m, &"a".repeat(247)), 24);
        // Encoded: each `/` takes three bytes.
        assert_eq!(commit(&m, &"/".repeat(90)), 24);

        let blocked = tempfile::tempdir().unwrap();
        std::fs::write(blocked.path().join("__consumer_offsets"), b"a file").unwrap();
        assert_eq!(commit(&manager(blocked.path()), "g"), 15);
    }

    /// gh #318: the hook the broker installs. An abort discards; a commit
    /// writes. Either fails with the offsets still staged for the retry:
    /// staged offsets left in the file after an abort would be committed by
    /// the producer's next transaction (gh #317).
    #[test]
    fn the_offset_hook_commits_discards_and_reports_failure() {
        use crate::txn_state::TxnOffsetHook;
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let key = offset_key("t", 0);
        let staged = || HashMap::from([(key.clone(), 555)]);
        let committed = |m: &Manager| {
            let spec = FetchSpec {
                topic: "t".to_owned(),
                partitions: vec![0],
            };
            m.offsets
                .fetch("g", std::slice::from_ref(&spec))
                .get(&key)
                .copied()
        };

        m.offsets.store_pending("g", 7, staged()).unwrap();
        m.on_end_txn("g", 7, false).unwrap();
        assert!(m.offsets.pending_for("g", 7).is_none());
        assert_eq!(committed(&m), Some(-1));

        // A directory that can't be written.
        m.offsets.store_pending("g", 7, staged()).unwrap();
        let dir = tmp.path().join("__consumer_offsets");
        let aside = tmp.path().join("aside");
        std::fs::rename(&dir, &aside).unwrap();
        std::fs::write(&dir, b"x").unwrap();
        assert!(m.on_end_txn("g", 7, false).is_err());
        assert!(m.on_end_txn("g", 7, true).is_err());
        assert!(m.offsets.pending_for("g", 7).is_some());

        std::fs::remove_file(&dir).unwrap();
        std::fs::rename(&aside, &dir).unwrap();
        m.on_end_txn("g", 7, true).unwrap();
        assert_eq!(committed(&m), Some(555));
        // Idempotent: a retry after a later step failed finds nothing staged.
        m.on_end_txn("g", 7, true).unwrap();
        assert_eq!(committed(&m), Some(555));
    }

    /// gh #318: a group that has moved off this broker isn't written from
    /// here. A commit rewrites the whole file from this broker's cache, which
    /// would roll the new coordinator's offsets back. Its staged offsets stay
    /// in the file, for the coordinator (gh #317).
    #[test]
    fn the_offset_hook_never_writes_a_group_this_broker_doesnt_coordinate() {
        use crate::txn_state::TxnOffsetHook;
        struct Nobody;
        impl GroupAssignmentSource for Nobody {
            fn owns_group(&self, _: &str) -> bool {
                false
            }
            fn group_coordinator(&self, _: &str) -> Option<BrokerId> {
                Some("kaas-1".to_owned())
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let key = offset_key("t", 0);
        assert_eq!(
            m.offset_commit("g", HashMap::from([(key.clone(), 100)]), HashMap::new()),
            0
        );
        m.offsets
            .store_pending("g", 7, HashMap::from([(key.clone(), 555)]))
            .unwrap();
        m.set_group_assignment_source(Arc::new(Nobody));

        m.on_end_txn("g", 7, true).unwrap();
        assert!(!m.offsets.has_group("g"), "the cache wasn't dropped");
        let fresh = OffsetStore::new(tmp.path());
        assert_eq!(
            fresh.pending_for("g", 7),
            Some(HashMap::from([(key.clone(), 555)]))
        );
        let spec = FetchSpec {
            topic: "t".to_owned(),
            partitions: vec![0],
        };
        let got = fresh.fetch("g", std::slice::from_ref(&spec));
        assert_eq!(got.get(&key), Some(&100), "the file was rewritten");
    }

    /// gh #318: a delete that didn't land answers a retriable 15, leaves the
    /// offsets where they were, and works on the retry. DeleteGroups used to
    /// answer 0 with the file still there, and OffsetDelete 3 per partition.
    #[test]
    fn a_delete_that_fails_answers_15_and_the_retry_works() {
        let tmp = tempfile::tempdir().unwrap();
        let m = manager(tmp.path());
        let key = offset_key("t", 0);
        let commit = HashMap::from([(key.clone(), 7)]);
        assert_eq!(m.offset_commit("g", commit, HashMap::new()), 0);

        let dir = tmp.path().join("__consumer_offsets");
        let aside = tmp.path().join("aside");
        std::fs::rename(&dir, &aside).unwrap();
        std::fs::write(&dir, b"x").unwrap();
        assert_eq!(m.delete_group("g"), 15);
        assert_eq!(m.delete_offsets("g", std::slice::from_ref(&key)).0, 15);
        assert!(m.offsets.has_offsets("g"));
        std::fs::remove_file(&dir).unwrap();
        std::fs::rename(&aside, &dir).unwrap();

        let (code, removed) = m.delete_offsets("g", std::slice::from_ref(&key));
        assert_eq!((code, removed.get(&key)), (0, Some(&true)));
        assert_eq!(m.delete_group("g"), 0);
        assert_eq!(m.delete_group("g"), 69);
    }
}
