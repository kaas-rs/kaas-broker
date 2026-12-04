//! Cross-broker COMMIT / ABORT marker dispatch via the shared PVC.
//!
//! Kaas's answer to Apache's `WriteTxnMarkers` RPC (gh #175). Where
//! Apache uses a Kafka-wire RPC from the txn coordinator broker to
//! each partition's leader, kaas writes one JSON file per
//! `(transaction, target_broker)` under
//! `<data_dir>/__cluster/marker_queue/to-<target>/`. Every broker
//! polls its own `to-<self>/` directory via `MarkerWatcher` and
//! applies the markers as control-batch appends — same pattern as
//! `FenceLog` / `FenceWatcher`.
//!
//! Idempotency is layered:
//!
//! 1. File name is `<pid>-<epoch>-t<txn_seq>.json`, so a coordinator's
//!    retry for the same transaction overwrites the prior entry rather
//!    than piling up, and the producer's next transaction gets a file of
//!    its own (gh #348).
//! 2. The receiver deletes the file after successful application.
//! 3. Duplicate application (file replayed after restart) just
//!    appends an extra control batch to the partition — wasteful,
//!    not incorrect, because the transaction is still prepared until
//!    every copy is gone (see below).
//!
//! # Acknowledgements (gh #348)
//!
//! A transaction stays prepared until its markers are on the partitions,
//! not just in the queue, as Apache's does: the producer's next transaction
//! runs at the same PID and epoch, so a COMMIT that landed after it started
//! would close its records too. A broker that has appended a queue entry's
//! markers says so with an ack file in `acks/`, named
//! `<stem>-<broker>-<hash>.json`, which it writes before it deletes the
//! entry. The coordinator completes the transaction once acks cover every
//! partition it queued and no live broker's inbox holds a copy of the
//! entry, so no marker for it can land afterwards.
//!
//! A broker that writes acks says so once, with a file named after itself
//! in `ackers/`. A coordinator doesn't wait for acks from a broker without
//! one, such as one still on the previous release during a rolling upgrade:
//! that broker's markers count as placed once queued, as before.
//!
//! # File names (gh #316)
//!
//! An inbox has more than one writer, so names say who wrote what. Every
//! name ends in the transaction's stem, `<pid>-<epoch>-t<txn_seq>`
//! (`<pid>-<epoch>` from a coordinator older than gh #348), so the copies of
//! one transaction's entry can be found by name:
//!
//! - `<stem>.json`: written by the transaction's coordinator.
//! - `c-<unique>-<stem>.json`: a file the inbox's own broker has claimed,
//!   by renaming it, before it reads it. Only that broker writes these
//!   names, so it can rewrite one with the partitions still owed, and a
//!   coordinator writing `<stem>.json` again can't be overwritten or
//!   deleted along with it.
//! - `f-<from>-<hash>-<stem>.json`: partitions `<from>` found in its inbox
//!   and forwarded here because this broker leads them now. The hash covers
//!   the claimed file it came from and the partitions, so forwarding the
//!   same thing again after a crash rewrites the same file.

use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

use crate::atomic_write::atomic_write_json;
use crate::TxnTopic;

/// Conventional directory inside `<data_dir>/__cluster/` where all
/// brokers publish marker queue entries.
pub const MARKER_QUEUE_DIR_NAME: &str = "marker_queue";

/// Where brokers acknowledge applied entries, under the queue's root.
const ACKS_DIR_NAME: &str = "acks";
/// Where brokers that write acks say so, under the queue's root.
const ACKERS_DIR_NAME: &str = "ackers";
/// Prefix of an inbox directory, under the queue's root.
const INBOX_PREFIX: &str = "to-";

/// One enqueued marker dispatch — the unit a receiver applies.
/// JSON shape is broker-version-portable; new fields must default
/// to a sensible no-op so an older receiver doesn't choke on a
/// newer writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkerEntry {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    /// `true` for COMMIT, `false` for ABORT.
    pub commit: bool,
    pub coordinator_epoch: i32,
    pub partitions: Vec<TxnTopic>,
    /// The coordinator's number for the transaction (`TxnEntry::txn_seq`,
    /// gh #348). Zero from a coordinator older than that, which doesn't
    /// wait for acks.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub txn_seq: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

impl MarkerEntry {
    /// The transaction's stem, which every copy of this entry's name ends in.
    pub fn stem(&self) -> String {
        instance_stem(self.producer_id, self.producer_epoch, self.txn_seq)
    }
}

/// `<pid>-<epoch>-t<txn_seq>`, or `<pid>-<epoch>` for `txn_seq` 0. See the
/// module docs.
pub fn instance_stem(producer_id: i64, producer_epoch: i16, txn_seq: u64) -> String {
    if txn_seq == 0 {
        format!("{producer_id}-{producer_epoch}")
    } else {
        format!("{producer_id}-{producer_epoch}-t{txn_seq}")
    }
}

/// Whether queue file `name` is a copy of the entry with stem `stem`.
pub fn belongs_to(name: &str, stem: &str) -> bool {
    name.strip_suffix(".json")
        .and_then(|n| n.strip_suffix(stem))
        .is_some_and(|rest| rest.is_empty() || rest.ends_with('-'))
}

/// A broker's word that it has appended the markers of `partitions` for one
/// transaction, or found them gone (gh #348).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkerAck {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub txn_seq: u64,
    /// `true` for COMMIT, `false` for ABORT.
    pub commit: bool,
    pub partitions: Vec<TxnTopic>,
}

/// Per-cluster marker queue. Cheap to construct — opens no files
/// until `enqueue` is called.
#[derive(Debug, Clone)]
pub struct MarkerQueue {
    root: PathBuf,
}

impl MarkerQueue {
    /// Open (creating-on-demand) the marker-queue root under
    /// `cluster_dir/marker_queue/`. The per-target subdirectories
    /// are created lazily on `enqueue`.
    pub fn open(cluster_dir: &Path) -> io::Result<Self> {
        let root = cluster_dir.join(MARKER_QUEUE_DIR_NAME);
        crate::atomic_write::create_dir_all_durable(&root)?;
        Ok(Self { root })
    }

    /// Conventional directory the receiver polls.
    pub fn inbox(&self, broker_id: &str) -> PathBuf {
        self.root.join(format!("to-{broker_id}"))
    }

    /// Atomically write an entry into `to-<target_broker>/`, as
    /// `<stem>.json`: a retry for the same transaction overwrites the prior
    /// content rather than piling up.
    pub fn enqueue(&self, target_broker: &str, entry: &MarkerEntry) -> io::Result<()> {
        let name = format!("{}.json", entry.stem());
        self.write_entry(target_broker, &name, entry)
    }

    /// Atomically write `entry` as `name` in `to-<target_broker>/`, replacing
    /// a file of that name. See the module docs for who may write which name.
    pub fn write_entry(
        &self,
        target_broker: &str,
        name: &str,
        entry: &MarkerEntry,
    ) -> io::Result<()> {
        if target_broker.is_empty() || target_broker.contains('/') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("marker queue: bad target broker {target_broker:?}"),
            ));
        }
        if name.contains('/') || name.starts_with('.') || !name.ends_with(".json") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("marker queue: bad entry name {name:?}"),
            ));
        }
        let inbox = self.inbox(target_broker);
        crate::atomic_write::create_dir_all_durable(&inbox)?;
        atomic_write_json(&inbox, name, entry)
    }

    /// Snapshot the pending entries in a target broker's inbox.
    /// Tests use this to inspect the on-disk shape without a
    /// `MarkerWatcher`. Returns `Vec<(file_name, entry)>`.
    pub fn list(&self, target_broker: &str) -> io::Result<Vec<(String, MarkerEntry)>> {
        let inbox = self.inbox(target_broker);
        let entries = match fs::read_dir(&inbox) {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut out = Vec::new();
        for e in entries.flatten() {
            let name = match e.file_name().into_string() {
                Ok(n) => n,
                Err(_) => continue,
            };
            if !name.ends_with(".json") {
                continue;
            }
            let data = fs::read(e.path())?;
            if data.is_empty() {
                continue;
            }
            let entry: MarkerEntry = serde_json::from_slice(&data).map_err(io::Error::other)?;
            out.push((name, entry));
        }
        Ok(out)
    }

    /// Say that `broker` writes acks. Once is enough: the file stays.
    pub fn advertise_acks(&self, broker: &str) -> io::Result<()> {
        if broker.is_empty() || broker.contains('/') || broker.starts_with('.') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("marker queue: bad broker id {broker:?}"),
            ));
        }
        atomic_write_json(
            &self.root.join(ACKERS_DIR_NAME),
            &format!("{broker}.json"),
            &serde_json::json!({ "acks": 1 }),
        )
    }

    /// The brokers that write acks. A listing rather than a lookup per
    /// broker: an NFS client may cache that a name doesn't exist, where
    /// opening the directory checks it again.
    pub fn ackers(&self) -> io::Result<HashSet<String>> {
        let entries = match fs::read_dir(self.root.join(ACKERS_DIR_NAME)) {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashSet::new()),
            Err(e) => return Err(e),
        };
        Ok(entries
            .flatten()
            .filter_map(|e| {
                e.file_name()
                    .into_string()
                    .ok()?
                    .strip_suffix(".json")
                    .map(str::to_owned)
            })
            .collect())
    }

    /// Write `ack` as `name` (see [`ack_name`]), replacing a file of that
    /// name.
    pub fn write_ack(&self, name: &str, ack: &MarkerAck) -> io::Result<()> {
        if name.contains('/') || name.starts_with('.') || !name.ends_with(".json") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("marker queue: bad ack name {name:?}"),
            ));
        }
        atomic_write_json(&self.root.join(ACKS_DIR_NAME), name, ack)
    }

    /// Every ack for the transaction with stem `stem`, by file name. One that
    /// doesn't decode is left out: acks are written whole, so it never will.
    pub fn acks_for(&self, stem: &str) -> io::Result<Vec<(String, MarkerAck)>> {
        let prefix = format!("{stem}-");
        self.read_acks(|name, _| name.starts_with(&prefix))
    }

    /// Every ack written longer ago than `age`, by file name.
    pub fn acks_older_than(&self, age: Duration) -> io::Result<Vec<(String, MarkerAck)>> {
        let now = SystemTime::now();
        self.read_acks(|_, e| {
            e.metadata()
                .and_then(|m| m.modified())
                .is_ok_and(|t| now.duration_since(t).is_ok_and(|d| d > age))
        })
    }

    fn read_acks(
        &self,
        keep: impl Fn(&str, &fs::DirEntry) -> bool,
    ) -> io::Result<Vec<(String, MarkerAck)>> {
        let dir = self.root.join(ACKS_DIR_NAME);
        let entries = match fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut out = Vec::new();
        for e in entries.flatten() {
            let Ok(name) = e.file_name().into_string() else {
                continue;
            };
            if !name.ends_with(".json") || !keep(&name, &e) {
                continue;
            }
            let data = match fs::read(e.path()) {
                Ok(d) => d,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            if let Ok(ack) = serde_json::from_slice::<MarkerAck>(&data) {
                out.push((name, ack));
            }
        }
        Ok(out)
    }

    /// Delete ack `name`. One already gone is fine.
    pub fn remove_ack(&self, name: &str) -> io::Result<()> {
        match fs::remove_file(self.root.join(ACKS_DIR_NAME).join(name)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Whether any inbox whose broker `live` accepts holds a copy of the
    /// entry with stem `stem`: the coordinator's, a claimed one, or a
    /// forward.
    pub fn has_copies(&self, stem: &str, live: impl Fn(&str) -> bool) -> io::Result<bool> {
        let entries = match fs::read_dir(&self.root) {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        };
        for e in entries.flatten() {
            let Ok(dir) = e.file_name().into_string() else {
                continue;
            };
            let Some(broker) = dir.strip_prefix(INBOX_PREFIX) else {
                continue;
            };
            if !live(broker) {
                continue;
            }
            let files = match fs::read_dir(e.path()) {
                Ok(f) => f,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            for f in files.flatten() {
                if f.file_name().to_str().is_some_and(|n| belongs_to(n, stem)) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// The name `applier` gives its ack for `partitions` of queue file `source`.
/// Acking the same thing again after a crash rewrites the same file.
pub fn ack_name(stem: &str, applier: &str, source: &str, partitions: &[TxnTopic]) -> String {
    let mut h = Fnv64::default();
    h.write(applier.as_bytes());
    h.write(&[0]);
    h.write(source.as_bytes());
    hash_partitions(&mut h, partitions);
    format!("{stem}-{applier}-{:016x}.json", h.0)
}

/// `(topic, partition)` pairs, for comparing partition lists.
pub fn partition_set(partitions: &[TxnTopic]) -> BTreeSet<(String, i32)> {
    partitions
        .iter()
        .flat_map(|t| t.partitions.iter().map(move |p| (t.topic.clone(), *p)))
        .collect()
}

/// The inverse of [`partition_set`], grouped by topic.
pub fn grouped(set: &BTreeSet<(String, i32)>) -> Vec<TxnTopic> {
    let mut out: Vec<TxnTopic> = Vec::new();
    for (topic, p) in set {
        match out.last_mut() {
            Some(t) if &t.topic == topic => t.partitions.push(*p),
            _ => out.push(TxnTopic {
                topic: topic.clone(),
                partitions: vec![*p],
            }),
        }
    }
    out
}

/// Conventional helper for the dispatcher side.
pub fn marker_queue_dir(cluster_dir: &Path) -> PathBuf {
    cluster_dir.join(MARKER_QUEUE_DIR_NAME)
}

const CLAIMED_PREFIX: &str = "c-";

/// Whether `name` is a file an inbox's broker has already claimed.
pub fn is_claimed(name: &str) -> bool {
    name.starts_with(CLAIMED_PREFIX)
}

/// The name a broker renames `name` to when it claims it. `unique` must not
/// repeat in that inbox.
pub fn claimed_name(name: &str, unique: u128) -> String {
    let stem = name.strip_suffix(".json").unwrap_or(name);
    format!("{CLAIMED_PREFIX}{unique:x}-{stem}.json")
}

/// The name `from` gives the `partitions` of its claimed file `claimed`, a
/// copy of the entry with stem `stem`, that it forwards to another broker's
/// inbox.
pub fn forwarded_name(from: &str, claimed: &str, partitions: &[TxnTopic], stem: &str) -> String {
    let mut h = Fnv64::default();
    h.write(from.as_bytes());
    h.write(&[0]);
    h.write(claimed.as_bytes());
    hash_partitions(&mut h, partitions);
    format!("f-{from}-{:016x}-{stem}.json", h.0)
}

fn hash_partitions(h: &mut Fnv64, partitions: &[TxnTopic]) {
    for t in partitions {
        h.write(&[0]);
        h.write(t.topic.as_bytes());
        for p in &t.partitions {
            h.write(&p.to_be_bytes());
        }
    }
}

/// FNV-1a, 64-bit: stable across builds, unlike `DefaultHasher`.
struct Fnv64(u64);

impl Default for Fnv64 {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Fnv64 {
    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 ^= u64::from(*b);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_entry() -> MarkerEntry {
        MarkerEntry {
            transactional_id: "tx-1".to_owned(),
            producer_id: 42,
            producer_epoch: 3,
            commit: true,
            coordinator_epoch: 7,
            partitions: vec![TxnTopic {
                topic: "t".to_owned(),
                partitions: vec![0, 1, 2],
            }],
            txn_seq: 0,
        }
    }

    #[test]
    fn enqueue_then_list_roundtrips() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        q.enqueue("kaas-1", &sample_entry()).unwrap();
        let pending = q.list("kaas-1").unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, "42-3.json");
        assert_eq!(pending[0].1, sample_entry());
    }

    #[test]
    fn enqueue_is_idempotent_on_same_pid_epoch() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        q.enqueue("kaas-1", &sample_entry()).unwrap();
        // Second enqueue with the same (pid, epoch) overwrites —
        // not a second file.
        q.enqueue("kaas-1", &sample_entry()).unwrap();
        assert_eq!(q.list("kaas-1").unwrap().len(), 1);
    }

    #[test]
    fn different_targets_get_separate_inboxes() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        q.enqueue("kaas-1", &sample_entry()).unwrap();
        q.enqueue("kaas-2", &sample_entry()).unwrap();
        assert_eq!(q.list("kaas-1").unwrap().len(), 1);
        assert_eq!(q.list("kaas-2").unwrap().len(), 1);
    }

    #[test]
    fn empty_target_broker_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        let err = q.enqueue("", &sample_entry()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn an_entry_name_must_stay_a_json_file_in_its_inbox() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        for (target, name) in [
            ("kaas-1", "../x.json"),
            ("kaas-1", ".hidden.json"),
            ("kaas-1", "x.json.tmp"),
            ("../kaas-1", "x.json"),
        ] {
            let err = q.write_entry(target, name, &sample_entry()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{target} {name}");
        }
        q.write_entry("kaas-1", "f-kaas-0-1.json", &sample_entry())
            .unwrap();
        assert_eq!(q.list("kaas-1").unwrap()[0].0, "f-kaas-0-1.json");
    }

    fn parts(p: Vec<i32>) -> Vec<TxnTopic> {
        vec![TxnTopic {
            topic: "t".to_owned(),
            partitions: p,
        }]
    }

    /// gh #316: claimed and forwarded names never collide with what a
    /// coordinator writes, and a forward of the same partitions from the same
    /// claimed file is the same file.
    #[test]
    fn claimed_and_forwarded_names() {
        let claimed = claimed_name("42-3-t5.json", 0xabc);
        assert_eq!(claimed, "c-abc-42-3-t5.json");
        assert!(is_claimed(&claimed));
        assert!(!is_claimed("42-3-t5.json"));
        assert!(!is_claimed(&forwarded_name(
            "kaas-0",
            &claimed,
            &[],
            "42-3-t5"
        )));

        let a = forwarded_name("kaas-0", &claimed, &parts(vec![0]), "42-3-t5");
        assert_eq!(
            a,
            forwarded_name("kaas-0", &claimed, &parts(vec![0]), "42-3-t5")
        );
        assert!(a.starts_with("f-kaas-0-") && a.ends_with("-42-3-t5.json"));
        for other in [
            forwarded_name("kaas-0", &claimed, &parts(vec![1]), "42-3-t5"),
            forwarded_name("kaas-0", "c-abd-42-3-t5.json", &parts(vec![0]), "42-3-t5"),
            forwarded_name("kaas-2", &claimed, &parts(vec![0]), "42-3-t5"),
        ] {
            assert_ne!(a, other);
        }
    }

    /// gh #348: each transaction of a producer session gets its own file, and
    /// every copy of it, claimed or forwarded, can be told apart by name from
    /// any other transaction's.
    #[test]
    fn every_copy_of_an_entry_carries_its_transaction() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        let first = MarkerEntry {
            txn_seq: 1,
            ..sample_entry()
        };
        let second = MarkerEntry {
            txn_seq: 2,
            ..sample_entry()
        };
        q.enqueue("kaas-1", &first).unwrap();
        q.enqueue("kaas-1", &second).unwrap();
        let mut names: Vec<String> = q.list("kaas-1").unwrap().into_iter().map(|e| e.0).collect();
        names.sort();
        assert_eq!(names, ["42-3-t1.json", "42-3-t2.json"]);
        assert_eq!(first.stem(), "42-3-t1");
        assert_eq!(sample_entry().stem(), "42-3", "an older coordinator's name");

        let stem = first.stem();
        let claimed = claimed_name("42-3-t1.json", 0x1);
        for name in [
            "42-3-t1.json".to_owned(),
            claimed.clone(),
            forwarded_name("kaas-0", &claimed, &parts(vec![0]), &stem),
            claimed_name(&forwarded_name("kaas-0", &claimed, &[], &stem), 0x2),
        ] {
            assert!(belongs_to(&name, &stem), "{name}");
        }
        for name in [
            "42-3-t11.json",
            "142-3-t1.json",
            "c-1-142-3-t1.json",
            "42-3-t1.json.tmp",
            "c-1-42-3-t1.json.bad",
            "42-3.json",
        ] {
            assert!(!belongs_to(name, &stem), "{name}");
        }
    }

    /// gh #348: acks are found by the transaction they're for, deleted by
    /// name, and an inbox copy is found in any live broker's inbox.
    #[test]
    fn acks_ackers_and_copies() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        let ack = |seq: u64| MarkerAck {
            transactional_id: "tx-1".to_owned(),
            producer_id: 42,
            producer_epoch: 3,
            txn_seq: seq,
            commit: true,
            partitions: parts(vec![0]),
        };
        let mine = ack_name("42-3-t1", "kaas-1", "c-1-42-3-t1.json", &parts(vec![0]));
        assert_eq!(
            mine,
            ack_name("42-3-t1", "kaas-1", "c-1-42-3-t1.json", &parts(vec![0]))
        );
        assert_ne!(
            mine,
            ack_name("42-3-t1", "kaas-1", "c-1-42-3-t1.json", &parts(vec![1]))
        );
        q.write_ack(&mine, &ack(1)).unwrap();
        let other = ack_name("42-3-t11", "kaas-1", "42-3-t11.json", &parts(vec![0]));
        q.write_ack(&other, &ack(11)).unwrap();
        assert_eq!(q.acks_for("42-3-t1").unwrap(), [(mine.clone(), ack(1))]);
        assert!(q
            .acks_older_than(Duration::from_secs(3600))
            .unwrap()
            .is_empty());
        assert_eq!(q.acks_older_than(Duration::ZERO).unwrap().len(), 2);
        q.remove_ack(&mine).unwrap();
        q.remove_ack(&mine).unwrap();
        assert!(q.acks_for("42-3-t1").unwrap().is_empty());

        assert!(q.ackers().unwrap().is_empty());
        q.advertise_acks("kaas-1").unwrap();
        q.advertise_acks("kaas-1").unwrap();
        assert_eq!(q.ackers().unwrap(), HashSet::from(["kaas-1".to_owned()]));
        assert!(q.advertise_acks("../x").is_err());

        assert!(!q.has_copies("42-3-t1", |_| true).unwrap());
        q.write_entry(
            "kaas-2",
            &forwarded_name("kaas-1", "c-1-42-3-t1.json", &[], "42-3-t1"),
            &sample_entry(),
        )
        .unwrap();
        assert!(q.has_copies("42-3-t1", |_| true).unwrap());
        assert!(!q.has_copies("42-3-t1", |b| b != "kaas-2").unwrap());
        assert!(!q.has_copies("42-3-t2", |_| true).unwrap());
    }

    #[test]
    fn partition_sets_round_trip() {
        let list = vec![
            TxnTopic {
                topic: "b".to_owned(),
                partitions: vec![1, 0],
            },
            TxnTopic {
                topic: "a".to_owned(),
                partitions: vec![2],
            },
        ];
        let set = partition_set(&list);
        assert_eq!(set.len(), 3);
        assert_eq!(
            grouped(&set),
            [
                TxnTopic {
                    topic: "a".to_owned(),
                    partitions: vec![2],
                },
                TxnTopic {
                    topic: "b".to_owned(),
                    partitions: vec![0, 1],
                },
            ]
        );
    }

    #[test]
    fn list_on_missing_inbox_is_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        assert!(q.list("kaas-nobody").unwrap().is_empty());
    }

    #[test]
    fn inbox_path_uses_to_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let q = MarkerQueue::open(tmp.path()).unwrap();
        let inbox = q.inbox("kaas-3");
        assert_eq!(inbox.file_name().unwrap(), "to-kaas-3");
    }

    #[test]
    fn marker_queue_dir_under_cluster() {
        let cluster = Path::new("/data/__cluster");
        assert_eq!(
            marker_queue_dir(cluster),
            Path::new("/data/__cluster/marker_queue")
        );
    }
}
