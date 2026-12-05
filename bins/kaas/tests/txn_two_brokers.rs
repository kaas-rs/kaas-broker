//! gh #348 end to end: transactions whose partition another broker leads.
//!
//! Two brokers share a cluster directory, as they share the RWX volume in
//! production: the txn slot files, `assignment.json` and the marker queue.
//! `kaas-0` coordinates the transactional id, and `kaas-1` leads the only
//! partition the transactions write to, so every COMMIT and ABORT marker
//! travels the queue and is appended by `kaas-1`'s own marker watcher, on its
//! own poll loop. The client is driven over real TCP with the kaas-codec
//! primitives, as in `tests/eos_v2.rs`, and like the Java producer it retries
//! `CONCURRENT_TRANSACTIONS` (51) after 20 ms.
//!
//! The producer runs back-to-back transactions that alternate commit and
//! abort, as Kafka Streams does. Before gh #348 the coordinator completed a
//! transaction as soon as its marker was queued, so the next one started
//! before the marker landed: its record joined the open transaction, the late
//! marker decided both, and with every transaction's entry named
//! `<pid>-<epoch>.json` one transaction's marker could replace another's. A
//! `read_committed` consumer then saw aborted records or lost committed
//! ones. Here it must see exactly the aborted transactions as aborted.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::as_conversions,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation
)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kaas_auth::{AllowAllAuthorizer, Authorizer, NoQuotaChecker, QuotaChecker};
use kaas_broker::txn_markers::BrokerMarkerApplier;
use kaas_broker::{
    AddPartitionsToTxnHandler, Assignment, Broker, BrokerAssignment, BrokerHealth, Coordinator,
    EndTxnHandler, FetchHandler, InitProducerIdHandler, LocalHeartbeat, LocalLeaseEpoch,
    MarkerWatcher, PartitionAssignment, PartitionRole, ProduceHandler, TopicMeta, TopicRegistry,
};
use kaas_codec::api::common::{
    write_array_len, write_nullable_bytes, write_nullable_str, write_str,
};
use kaas_codec::api::{add_partitions_to_txn, end_txn, fetch, init_producer_id, produce};
use kaas_codec::headers::{encode_request_header, HeaderVersion};
use kaas_codec::primitives::{write_i16, write_i32, write_i64, write_i8};
use kaas_codec::tagged;
use kaas_codec::RequestHeader;
use kaas_coordinator::{MarkerQueue, TxnStateStore};
use kaas_protocol::{Dispatcher, ListenerConfig, Server, ServerConfigBuilder};
use kaas_storage::{DiskStorageEngine, PartitionConfig, RealFs, StorageEngine};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

const TOPIC: &str = "t";
const CONCURRENT_TRANSACTIONS: i16 = 51;

/// One broker: its own data directory and engine, the shared cluster
/// directory, a marker watcher on its production poll, and a listener.
struct Node {
    broker: Arc<Broker>,
    sock: TcpStream,
    corr: i32,
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Node {
    /// `poll` overrides the marker watcher's production poll.
    async fn boot(id: i32, cluster: &Path, data: &Path, poll: Option<Duration>) -> Self {
        let engine: Arc<dyn StorageEngine> = Arc::new(DiskStorageEngine::new(
            Arc::new(RealFs::new()),
            data.to_path_buf(),
            PartitionConfig::default(),
        ));
        let topics = Arc::new(TopicRegistry::new());
        topics.insert(TopicMeta {
            name: TOPIC.to_owned(),
            partition_count: 1,
            topic_id: [0; 16],
        });
        topics.mark_synced();
        let authorizer: Arc<dyn Authorizer> = Arc::new(AllowAllAuthorizer);
        let quotas: Arc<dyn QuotaChecker> = Arc::new(NoQuotaChecker);
        let broker = Arc::new(Broker::with_auth(
            engine, topics, "kaas-two", id, authorizer, quotas,
        ));

        let coordinator = Coordinator::new(
            &broker.self_id,
            cluster,
            Arc::new(LocalLeaseEpoch),
            Arc::new(LocalHeartbeat),
        );
        assert!(coordinator.apply_if_new(), "load assignment.json");
        broker.install_coordinator(coordinator);
        broker.install_txn_state(Arc::new(TxnStateStore::open(cluster, 0).unwrap()));
        let queue = MarkerQueue::open(cluster).unwrap();
        broker.install_marker_queue(queue.clone());

        let cancel = CancellationToken::new();
        let mut watcher = MarkerWatcher::new(
            queue,
            broker.self_id.clone(),
            Arc::new(BrokerMarkerApplier::new(broker.clone())),
        );
        if let Some(poll) = poll {
            watcher = watcher.with_poll(poll);
        }
        let watcher = Arc::new(watcher);
        let mut tasks = vec![tokio::spawn(watcher.run(cancel.clone()))];

        let mut d = Dispatcher::new();
        d.register(0, 3, 9, Arc::new(ProduceHandler::new(broker.clone())));
        d.register(1, 4, 12, Arc::new(FetchHandler::new(broker.clone())));
        d.register(
            22,
            0,
            4,
            Arc::new(InitProducerIdHandler::new(broker.clone())),
        );
        d.register(
            24,
            0,
            3,
            Arc::new(AddPartitionsToTxnHandler::new(broker.clone())),
        );
        d.register(26, 0, 3, Arc::new(EndTxnHandler::new(broker.clone())));
        let server = Server::new(
            ServerConfigBuilder::new(vec![ListenerConfig {
                name: "internal".to_owned(),
                addr: "127.0.0.1:0".parse().unwrap(),
                pre_bound: None,
                tls_config: None,
                mtls: None,
            }]),
            Arc::new(d),
        );
        let (bound, dispatcher) = server.bind().await.unwrap();
        let port = bound.local_addrs()[0].1.port();
        let serve_cancel = cancel.clone();
        tasks.push(tokio::spawn(async move {
            bound.serve(dispatcher, serve_cancel).await;
        }));
        let sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        Self {
            broker,
            sock,
            corr: 0,
            cancel,
            tasks,
        }
    }

    async fn call(&mut self, api_key: i16, version: i16, body: &[u8]) -> Bytes {
        self.corr += 1;
        let mut frame = BytesMut::new();
        let header = RequestHeader {
            api_key,
            api_version: version,
            correlation_id: self.corr,
            client_id: Some("two-brokers".to_owned()),
        };
        encode_request_header(&mut frame, &header, HeaderVersion::V2).unwrap();
        frame.extend_from_slice(body);
        let len = i32::try_from(frame.len()).unwrap();
        self.sock.write_all(&len.to_be_bytes()).await.unwrap();
        self.sock.write_all(&frame).await.unwrap();
        let mut sz = [0u8; 4];
        self.sock.read_exact(&mut sz).await.unwrap();
        let mut buf = vec![0u8; i32::from_be_bytes(sz) as usize];
        self.sock.read_exact(&mut buf).await.unwrap();
        // Correlation id, then (flexible) an empty tag block.
        Bytes::copy_from_slice(&buf[5..])
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        drop(self.sock);
        for t in self.tasks {
            let _ = tokio::time::timeout(Duration::from_secs(5), t).await;
        }
        self.broker.engine.drain().await.unwrap();
    }
}

fn write_assignment(cluster: &Path) {
    let a = Assignment {
        controller_epoch: 1,
        assignment_version: 1,
        generated_at: "2026-01-01T00:00:00Z".to_owned(),
        controller: "kaas-0".to_owned(),
        brokers: ["kaas-0", "kaas-1"]
            .iter()
            .map(|id| BrokerAssignment {
                id: (*id).to_owned(),
                health: BrokerHealth::Alive,
                last_seen: "x".to_owned(),
            })
            .collect(),
        partitions: vec![PartitionAssignment {
            topic: TOPIC.to_owned(),
            partition: 0,
            broker: "kaas-1".to_owned(),
            epoch: 1,
            role: PartitionRole::Leader,
        }],
        consumer_groups: Vec::new(),
    };
    std::fs::write(
        cluster.join("assignment.json"),
        serde_json::to_vec(&a).unwrap(),
    )
    .unwrap();
}

// --- request bodies (headers are added by `Node::call`) ---

fn init_producer_id(txn_id: &str) -> Vec<u8> {
    let mut b = BytesMut::new();
    write_nullable_str(&mut b, Some(txn_id), true).unwrap();
    write_i32(&mut b, 60_000);
    write_i64(&mut b, -1);
    write_i16(&mut b, -1);
    tagged::write_empty(&mut b);
    b.to_vec()
}

fn add_partitions(txn_id: &str, pid: i64, epoch: i16) -> Vec<u8> {
    let mut b = BytesMut::new();
    write_str(&mut b, txn_id, true).unwrap();
    write_i64(&mut b, pid);
    write_i16(&mut b, epoch);
    write_array_len(&mut b, 1, true).unwrap();
    write_str(&mut b, TOPIC, true).unwrap();
    write_array_len(&mut b, 1, true).unwrap();
    write_i32(&mut b, 0);
    tagged::write_empty(&mut b);
    tagged::write_empty(&mut b);
    b.to_vec()
}

fn end_txn(txn_id: &str, pid: i64, epoch: i16, commit: bool) -> Vec<u8> {
    let mut b = BytesMut::new();
    write_str(&mut b, txn_id, true).unwrap();
    write_i64(&mut b, pid);
    write_i16(&mut b, epoch);
    write_i8(&mut b, i8::from(commit));
    tagged::write_empty(&mut b);
    b.to_vec()
}

fn produce(txn_id: &str, batch: &[u8]) -> Vec<u8> {
    let mut b = BytesMut::new();
    write_nullable_str(&mut b, Some(txn_id), true).unwrap();
    write_i16(&mut b, -1);
    write_i32(&mut b, 5_000);
    write_array_len(&mut b, 1, true).unwrap();
    write_str(&mut b, TOPIC, true).unwrap();
    write_array_len(&mut b, 1, true).unwrap();
    write_i32(&mut b, 0);
    write_nullable_bytes(&mut b, Some(batch), true).unwrap();
    tagged::write_empty(&mut b);
    tagged::write_empty(&mut b);
    tagged::write_empty(&mut b);
    b.to_vec()
}

fn fetch_read_committed() -> Vec<u8> {
    let mut b = BytesMut::new();
    write_i32(&mut b, -1); // replica_id
    write_i32(&mut b, 0); // max_wait_ms
    write_i32(&mut b, 1); // min_bytes
    write_i32(&mut b, 1024 * 1024);
    write_i8(&mut b, 1); // read_committed
    write_i32(&mut b, 0); // session_id
    write_i32(&mut b, -1); // session_epoch
    write_array_len(&mut b, 1, true).unwrap();
    write_str(&mut b, TOPIC, true).unwrap();
    write_array_len(&mut b, 1, true).unwrap();
    write_i32(&mut b, 0);
    write_i32(&mut b, -1); // current_leader_epoch
    write_i64(&mut b, 0); // fetch_offset
    write_i32(&mut b, -1); // last_fetched_epoch
    write_i64(&mut b, 0); // log_start_offset
    write_i32(&mut b, 1024 * 1024);
    tagged::write_empty(&mut b);
    tagged::write_empty(&mut b);
    write_array_len(&mut b, 0, true).unwrap(); // forgotten topics
    write_str(&mut b, "", true).unwrap(); // rack_id
    tagged::write_empty(&mut b);
    b.to_vec()
}

/// One transactional record under `(pid, epoch)` at `sequence`.
fn txn_batch(pid: i64, epoch: i16, sequence: i32) -> Bytes {
    let body_size = 49 + 16;
    let mut buf = vec![0u8; 12 + body_size];
    buf[8..12].copy_from_slice(&i32::try_from(body_size).unwrap().to_be_bytes());
    buf[16] = 2; // magic
    buf[21..23].copy_from_slice(&0x0010i16.to_be_bytes()); // transactional
    buf[35..43].copy_from_slice(&1_700_000_000_000i64.to_be_bytes());
    buf[43..51].copy_from_slice(&pid.to_be_bytes());
    buf[51..53].copy_from_slice(&epoch.to_be_bytes());
    buf[53..57].copy_from_slice(&sequence.to_be_bytes());
    buf[57..61].copy_from_slice(&1i32.to_be_bytes()); // record count
    let crc = kaas_codec::crc::compute(&buf[21..]);
    buf[17..21].copy_from_slice(&crc.to_be_bytes());
    Bytes::from(buf)
}

/// Run [`TRANSACTIONS`] back-to-back transactions alternating commit and
/// abort, with the partition leader's watcher polling every `poll`, check
/// what a `read_committed` consumer sees, and return how many times the
/// producer was told to wait for its previous transaction.
async fn alternate_commits_and_aborts(poll: Option<Duration>) -> usize {
    let cluster = tempfile::tempdir().unwrap();
    let (data0, data1) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_assignment(cluster.path());
    let mut coord = Node::boot(0, cluster.path(), data0.path(), None).await;
    let mut leader = Node::boot(1, cluster.path(), data1.path(), poll).await;
    // What the takeover driver does when kaas-1 is assigned the partition.
    leader.broker.engine.take_over(TOPIC, 0, 1).await.unwrap();

    let txn_id = (0..)
        .map(|i| format!("app-{i}"))
        .find(|id| coord.broker.owns_txn(id))
        .unwrap();
    let r = coord.call(22, 4, &init_producer_id(&txn_id)).await;
    let init = init_producer_id::decode_response(&mut r.clone(), 4).unwrap();
    assert_eq!(init.error_code, 0, "{init:?}");
    let (pid, epoch) = (init.producer_id, init.producer_epoch);

    let mut refused = 0;
    let mut aborted_at = Vec::new();
    for n in 0..TRANSACTIONS {
        let commit = n % 2 == 0;
        // The transaction's first AddPartitionsToTxn, retried on 51 after
        // 20 ms as the Java producer does while the previous one finishes.
        let mut tries = 0;
        loop {
            let r = coord
                .call(24, 3, &add_partitions(&txn_id, pid, epoch))
                .await;
            let apt = add_partitions_to_txn::decode_response(&mut r.clone(), 3).unwrap();
            let code = apt.results[0].partition_results[0].error_code;
            if code == 0 {
                break;
            }
            assert_eq!(code, CONCURRENT_TRANSACTIONS, "transaction {n}");
            refused += 1;
            tries += 1;
            assert!(tries < 500, "transaction {n} never started");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let r = leader
            .call(0, 9, &produce(&txn_id, &txn_batch(pid, epoch, n)))
            .await;
        let pr = produce::decode_response(&mut r.clone(), 9).unwrap();
        let part = &pr.responses[0].partition_responses[0];
        assert_eq!(part.error_code, 0, "transaction {n}: {pr:?}");
        if !commit {
            aborted_at.push(part.base_offset);
        }
        let r = coord
            .call(26, 3, &end_txn(&txn_id, pid, epoch, commit))
            .await;
        let et = end_txn::decode_response(&mut r.clone(), 3).unwrap();
        assert_eq!(et.error_code, 0, "transaction {n}: {et:?}");
    }

    // Wait for the last marker, then read as a read_committed consumer.
    let mut part = None;
    for _ in 0..200 {
        let r = leader.call(1, 12, &fetch_read_committed()).await;
        let fr = fetch::decode_response(&mut r.clone(), 12).unwrap();
        let p = fr.responses[0].partitions[0].clone();
        assert_eq!(p.error_code, 0, "{p:?}");
        let settled = p.last_stable_offset == p.high_watermark;
        part = Some(p);
        if settled {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let part = part.unwrap();
    assert_eq!(
        part.last_stable_offset, part.high_watermark,
        "a transaction was left open: {part:?}"
    );
    let mut got: Vec<i64> = part
        .aborted_transactions
        .iter()
        .map(|a| {
            assert_eq!(a.producer_id, pid);
            a.first_offset
        })
        .collect();
    got.sort_unstable();
    assert_eq!(
        got, aborted_at,
        "exactly the aborted transactions, each on its own (a record plus its marker each)"
    );
    assert_eq!(
        part.high_watermark,
        i64::from(TRANSACTIONS) * 2,
        "one record and one marker per transaction"
    );

    coord.shutdown().await;
    leader.shutdown().await;
    refused
}

const TRANSACTIONS: i32 = 10;

/// At the production poll the peer often appends a marker before the
/// producer's next request arrives, so whether the producer waits is down to
/// timing. What a consumer sees isn't.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn back_to_back_transactions_on_another_brokers_partition_keep_their_outcomes() {
    alternate_commits_and_aborts(None).await;
}

/// A slow peer, as on a loaded NFS volume: every transaction's successor has
/// to wait for its marker, and the outcomes still hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_next_transaction_waits_for_a_slow_peers_marker() {
    let refused = alternate_commits_and_aborts(Some(Duration::from_millis(250))).await;
    assert!(
        refused >= usize::try_from(TRANSACTIONS).unwrap() / 2,
        "the producer was only told to wait {refused} times"
    );
}
