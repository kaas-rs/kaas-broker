//! AddPartitionsToTxn handler (key 24, v0–v3).
//!
//! v0–v3 has no top-level `ErrorCode` field. A top-level rejection
//! (empty txn id / wrong coordinator / store not yet wired / store
//! error) is repeated across **every** partition in the response.
//! The Java client picks any one — they're all the same code.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use kaas_auth::{Operation, Principal, Resource};
use kaas_codec::api::add_partitions_to_txn;
use kaas_coordinator::{TxnStateError, TxnStateStore, TxnTopic};
use kaas_protocol::{ConnState, Handler, HandlerError};
use parking_lot::Mutex;

use super::principal_from;
use crate::broker::Broker;
use crate::txn_markers::{drive, Driven};

const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const ERR_INVALID_REQUEST: i16 = 42;
const ERR_NOT_COORDINATOR: i16 = 16;
const ERR_COORDINATOR_NOT_AVAILABLE: i16 = 15;
const ERR_INVALID_PRODUCER_ID_MAPPING: i16 = 49;
const ERR_PRODUCER_FENCED: i16 = 90;
const ERR_CONCURRENT_TRANSACTIONS: i16 = 51;
const ERR_INVALID_TXN_STATE: i16 = 48;
const ERR_TOPIC_AUTHZ_FAILED: i16 = 29;
const ERR_TXN_ID_AUTHZ_FAILED: i16 = 53;
const ERR_OPERATION_NOT_ATTEMPTED: i16 = 55;

#[derive(Debug)]
pub struct AddPartitionsToTxnHandler {
    broker: Arc<Broker>,
}

impl AddPartitionsToTxnHandler {
    pub fn new(broker: Arc<Broker>) -> Self {
        Self { broker }
    }
}

#[async_trait]
impl Handler for AddPartitionsToTxnHandler {
    async fn handle(
        &self,
        conn: &Mutex<ConnState>,
        version: i16,
        body: Bytes,
    ) -> Result<BytesMut, HandlerError> {
        let mut body = body;
        let req = add_partitions_to_txn::decode_request(&mut body, version)?;
        let principal = principal_from(conn);

        let mut resp = match self.classify(&principal, &req) {
            Some(code) => build_response(&req, code),
            None => match self.check_partitions(&principal, &req) {
                Some(resp) => resp,
                None => {
                    let code = match self.broker.txn_state() {
                        Some(store) => self.commit(&store, &req).await,
                        // classify already verified Some(_); this arm only
                        // fires under a concurrent uninstall (no current path).
                        None => ERR_COORDINATOR_NOT_AVAILABLE,
                    };
                    build_response(&req, code)
                }
            },
        };

        for p in resp
            .results
            .iter_mut()
            .flat_map(|t| &mut t.partition_results)
        {
            p.error_code = super::producer_fenced_for(p.error_code, version, 2);
        }
        let mut out = BytesMut::new();
        add_partitions_to_txn::encode_response(&mut out, &resp, version)?;
        Ok(out)
    }
}

impl AddPartitionsToTxnHandler {
    /// Top-level validation that doesn't need the store. Returns
    /// `Some(error_code)` to short-circuit; `None` means "request
    /// is valid, delegate to the store".
    fn classify(&self, principal: &Principal, req: &add_partitions_to_txn::Request) -> Option<i16> {
        if req.transactional_id.is_empty() {
            return Some(ERR_INVALID_REQUEST);
        }
        // gh #199 ACL gate, before routing is revealed.
        if !self.broker.authorizer.authorize(
            principal,
            &Resource::transactional_id(&req.transactional_id),
            Operation::Write,
        ) {
            return Some(ERR_TXN_ID_AUTHZ_FAILED);
        }
        if !self.broker.owns_txn(&req.transactional_id) {
            return Some(ERR_NOT_COORDINATOR);
        }
        if self.broker.txn_state().is_none() {
            // Boot window: store not yet wired.
            // COORDINATOR_NOT_AVAILABLE is retryable on the Java
            // client; INVALID_PRODUCER_ID_MAPPING would be terminal.
            return Some(ERR_COORDINATOR_NOT_AVAILABLE);
        }
        None
    }

    /// Apache's per-partition gate: a topic without `Write` answers
    /// `TOPIC_AUTHORIZATION_FAILED` (gh #199), a partition that doesn't exist
    /// `UNKNOWN_TOPIC_OR_PARTITION` (gh #314), and if either fired, NOTHING is
    /// added and the rest answer `OPERATION_NOT_ATTEMPTED`. Returns `None`
    /// when every partition passes.
    ///
    /// The existence check isn't only parity. EndTxn writes a marker to each
    /// partition recorded here, and writing creates the partition, so an
    /// unchecked name was a route outside the data dir and could conjure
    /// phantom partitions under a real topic.
    fn check_partitions(
        &self,
        principal: &Principal,
        req: &add_partitions_to_txn::Request,
    ) -> Option<add_partitions_to_txn::Response> {
        let denied: std::collections::HashSet<&str> = req
            .topics
            .iter()
            .filter(|t| {
                !self.broker.authorizer.authorize(
                    principal,
                    &Resource::topic(&t.name),
                    Operation::Write,
                )
            })
            .map(|t| t.name.as_str())
            .collect();
        let exists = |topic: &str, partition: i32| {
            self.broker
                .topics
                .get(topic)
                .is_some_and(|m| (0..m.partition_count).contains(&partition))
        };
        let all_pass = denied.is_empty()
            && req
                .topics
                .iter()
                .all(|t| t.partitions.iter().all(|p| exists(&t.name, *p)));
        if all_pass {
            return None;
        }
        let results = req
            .topics
            .iter()
            .map(|t| add_partitions_to_txn::TopicResult {
                name: t.name.clone(),
                partition_results: t
                    .partitions
                    .iter()
                    .map(|p| add_partitions_to_txn::PartitionResult {
                        partition_index: *p,
                        error_code: if denied.contains(t.name.as_str()) {
                            ERR_TOPIC_AUTHZ_FAILED
                        } else if !exists(&t.name, *p) {
                            ERR_UNKNOWN_TOPIC_OR_PARTITION
                        } else {
                            ERR_OPERATION_NOT_ATTEMPTED
                        },
                    })
                    .collect(),
            })
            .collect();
        Some(add_partitions_to_txn::Response {
            throttle_time_ms: 0,
            results,
        })
    }

    async fn commit(
        &self,
        store: &Arc<TxnStateStore>,
        req: &add_partitions_to_txn::Request,
    ) -> i16 {
        let additions: Vec<TxnTopic> = req
            .topics
            .iter()
            .map(|t| TxnTopic {
                topic: t.name.clone(),
                partitions: t.partitions.clone(),
            })
            .collect();
        let add = || {
            let (txn_id, additions) = (req.transactional_id.clone(), additions.clone());
            let (pid, epoch) = (req.producer_id, req.producer_epoch);
            self.broker.txn_store_io(store, move |s| {
                s.add_partitions(&txn_id, pid, epoch, &additions, now_ms())
            })
        };
        let mut added = add().await;
        // The previous transaction is still finishing: its markers aren't all
        // on their partitions yet (gh #348). Help it along, and answer for
        // real if that was all it needed; otherwise the producer retries.
        if matches!(added, Err(TxnStateError::Concurrent))
            && drive(&self.broker, store, &req.transactional_id).await == Driven::Complete
        {
            added = add().await;
        }
        match added {
            Ok(()) => 0,
            Err(e) => map_store_error(&e),
        }
    }
}

fn build_response(
    req: &add_partitions_to_txn::Request,
    err_code: i16,
) -> add_partitions_to_txn::Response {
    let results = req
        .topics
        .iter()
        .map(|t| add_partitions_to_txn::TopicResult {
            name: t.name.clone(),
            partition_results: t
                .partitions
                .iter()
                .map(|p| add_partitions_to_txn::PartitionResult {
                    partition_index: *p,
                    error_code: err_code,
                })
                .collect(),
        })
        .collect();
    add_partitions_to_txn::Response {
        throttle_time_ms: 0,
        results,
    }
}

fn map_store_error(err: &TxnStateError) -> i16 {
    match err {
        TxnStateError::EmptyTxnId => ERR_INVALID_REQUEST,
        TxnStateError::UnknownProducer => ERR_INVALID_PRODUCER_ID_MAPPING,
        TxnStateError::EpochFenced => ERR_PRODUCER_FENCED,
        TxnStateError::Concurrent => ERR_CONCURRENT_TRANSACTIONS,
        TxnStateError::InvalidState => ERR_INVALID_TXN_STATE,
        TxnStateError::Io(_) | TxnStateError::Decode(_) => ERR_COORDINATOR_NOT_AVAILABLE,
    }
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::topic_registry::TopicRegistry;
    use kaas_storage::{MemoryStorage, StorageEngine};
    use std::net::SocketAddr;
    use std::str::FromStr;

    fn conn() -> Mutex<ConnState> {
        Mutex::new(ConnState::new(
            "internal",
            SocketAddr::from_str("127.0.0.1:9092").unwrap(),
        ))
    }

    fn broker_with_txn() -> (tempfile::TempDir, Arc<Broker>) {
        let tmp = tempfile::tempdir().unwrap();
        let engine: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new());
        let topics = Arc::new(TopicRegistry::new());
        topics.insert(crate::topic_registry::TopicMeta {
            name: "t".to_owned(),
            partition_count: 2,
            topic_id: [0; 16],
        });
        let b = Arc::new(Broker::new(engine, topics, "test", 0));
        b.install_txn_state(Arc::new(TxnStateStore::open(tmp.path(), 0).unwrap()));
        (tmp, b)
    }

    fn encode_request(req: &add_partitions_to_txn::Request, version: i16) -> Bytes {
        use kaas_codec::api::common::{write_array_len, write_str};
        use kaas_codec::primitives::{write_i16, write_i32, write_i64};
        use kaas_codec::tagged;
        let flexible = version >= add_partitions_to_txn::MIN_FLEXIBLE;
        let mut w = BytesMut::new();
        write_str(&mut w, &req.transactional_id, flexible).unwrap();
        write_i64(&mut w, req.producer_id);
        write_i16(&mut w, req.producer_epoch);
        write_array_len(&mut w, req.topics.len(), flexible).unwrap();
        for t in &req.topics {
            write_str(&mut w, &t.name, flexible).unwrap();
            write_array_len(&mut w, t.partitions.len(), flexible).unwrap();
            for p in &t.partitions {
                write_i32(&mut w, *p);
            }
            if flexible {
                tagged::write_empty(&mut w);
            }
        }
        if flexible {
            tagged::write_empty(&mut w);
        }
        w.freeze()
    }

    pub(crate) async fn call(
        h: &AddPartitionsToTxnHandler,
        req: &add_partitions_to_txn::Request,
    ) -> add_partitions_to_txn::Response {
        let body = encode_request(req, 3);
        let out = h.handle(&conn(), 3, body).await.unwrap();
        let mut r = out.freeze();
        add_partitions_to_txn::decode_response(&mut r, 3).unwrap()
    }

    fn broker_with_txn_and_auth(
        auth: Arc<dyn kaas_auth::Authorizer>,
    ) -> (tempfile::TempDir, Arc<Broker>) {
        let tmp = tempfile::tempdir().unwrap();
        let engine: Arc<dyn StorageEngine> = Arc::new(MemoryStorage::new());
        let topics = Arc::new(TopicRegistry::new());
        for name in ["allowed", "secret", "t", "orders", "audit"] {
            topics.insert(crate::topic_registry::TopicMeta {
                name: name.to_owned(),
                partition_count: 2,
                topic_id: [0; 16],
            });
        }
        let b = Arc::new(Broker::with_auth(
            engine,
            topics,
            "test",
            0,
            auth,
            Arc::new(kaas_auth::NoQuotaChecker),
        ));
        b.install_txn_state(Arc::new(TxnStateStore::open(tmp.path(), 0).unwrap()));
        (tmp, b)
    }

    /// gh #199: no `Write` on the txn id -> 53 on every partition.
    #[tokio::test]
    async fn denied_txn_id_returns_authz_failed() {
        use crate::handlers::test_authz::DenyNamedAuthorizer;
        let (_t, b) = broker_with_txn_and_auth(Arc::new(DenyNamedAuthorizer("tx-1")));
        let h = AddPartitionsToTxnHandler::new(b);
        let req = add_partitions_to_txn::Request {
            transactional_id: "tx-1".into(),
            producer_id: 1,
            producer_epoch: 0,
            topics: vec![add_partitions_to_txn::Topic {
                name: "t".into(),
                partitions: vec![0],
            }],
        };
        let resp = call(&h, &req).await;
        for tr in &resp.results {
            for pr in &tr.partition_results {
                assert_eq!(pr.error_code, ERR_TXN_ID_AUTHZ_FAILED);
            }
        }
    }

    /// gh #199: a denied topic fails the whole request — Apache's
    /// shape: denied topics answer 29, the rest 55, and NOTHING is
    /// added to the transaction.
    #[tokio::test]
    async fn denied_topic_fails_all_and_commits_nothing() {
        use crate::handlers::test_authz::DenyNamedAuthorizer;
        let (_t, b) = broker_with_txn_and_auth(Arc::new(DenyNamedAuthorizer("secret")));
        let store = b.txn_state().unwrap();
        let (pid, epoch) = store.get_or_allocate("tx-1", || 42).unwrap();
        let h = AddPartitionsToTxnHandler::new(b);
        let req = add_partitions_to_txn::Request {
            transactional_id: "tx-1".into(),
            producer_id: pid,
            producer_epoch: epoch,
            topics: vec![
                add_partitions_to_txn::Topic {
                    name: "t".into(),
                    partitions: vec![0],
                },
                add_partitions_to_txn::Topic {
                    name: "secret".into(),
                    partitions: vec![0],
                },
            ],
        };
        let resp = call(&h, &req).await;
        for tr in &resp.results {
            let want = if tr.name == "secret" {
                ERR_TOPIC_AUTHZ_FAILED
            } else {
                ERR_OPERATION_NOT_ATTEMPTED
            };
            for pr in &tr.partition_results {
                assert_eq!(pr.error_code, want, "topic {}", tr.name);
            }
        }
        let snap = store.snapshot();
        assert!(
            snap["tx-1"].partitions.is_empty(),
            "denied request must not add partitions to the txn"
        );
    }

    #[tokio::test]
    async fn empty_txn_id_returns_invalid_request_per_partition() {
        let (_t, b) = broker_with_txn();
        let h = AddPartitionsToTxnHandler::new(b);
        let req = add_partitions_to_txn::Request {
            transactional_id: String::new(),
            producer_id: 1,
            producer_epoch: 0,
            topics: vec![add_partitions_to_txn::Topic {
                name: "t".into(),
                partitions: vec![0, 1],
            }],
        };
        let resp = call(&h, &req).await;
        for tr in &resp.results {
            for pr in &tr.partition_results {
                assert_eq!(pr.error_code, ERR_INVALID_REQUEST);
            }
        }
    }

    #[tokio::test]
    async fn unknown_producer_maps_to_invalid_producer_id_mapping() {
        let (_t, b) = broker_with_txn();
        let h = AddPartitionsToTxnHandler::new(b);
        let req = add_partitions_to_txn::Request {
            transactional_id: "tx-1".into(),
            producer_id: 999,
            producer_epoch: 0,
            topics: vec![add_partitions_to_txn::Topic {
                name: "t".into(),
                partitions: vec![0],
            }],
        };
        let resp = call(&h, &req).await;
        for tr in &resp.results {
            for pr in &tr.partition_results {
                assert_eq!(pr.error_code, ERR_INVALID_PRODUCER_ID_MAPPING);
            }
        }
    }

    #[tokio::test]
    async fn happy_path_with_pre_allocated_producer() {
        let (_t, b) = broker_with_txn();
        // Pre-allocate a PID via the store so add_partitions matches.
        let store = b.txn_state().unwrap();
        let next_pid = || 42_i64;
        let (pid, epoch) = store.get_or_allocate("tx-1", next_pid).unwrap();

        let h = AddPartitionsToTxnHandler::new(b);
        let req = add_partitions_to_txn::Request {
            transactional_id: "tx-1".into(),
            producer_id: pid,
            producer_epoch: epoch,
            topics: vec![add_partitions_to_txn::Topic {
                name: "t".into(),
                partitions: vec![0, 1],
            }],
        };
        let resp = call(&h, &req).await;
        for tr in &resp.results {
            for pr in &tr.partition_results {
                assert_eq!(pr.error_code, 0);
            }
        }
    }

    /// gh #285 (KIP-588): AddPartitionsToTxn learned PRODUCER_FENCED (90)
    /// at v2. A v1 client gets INVALID_PRODUCER_EPOCH (47), on every
    /// partition.
    #[tokio::test]
    async fn a_pre_v2_client_is_fenced_with_invalid_producer_epoch() {
        let (_t, b) = broker_with_txn();
        let store = b.txn_state().unwrap();
        let (pid, _epoch) = store.get_or_allocate("tx-1", || 42).unwrap();
        let h = AddPartitionsToTxnHandler::new(b);
        let req = add_partitions_to_txn::Request {
            transactional_id: "tx-1".into(),
            producer_id: pid,
            producer_epoch: 99,
            topics: vec![add_partitions_to_txn::Topic {
                name: "t".into(),
                partitions: vec![0],
            }],
        };
        for (version, want) in [(1, 47), (2, 90)] {
            let out = h
                .handle(&conn(), version, encode_request(&req, version))
                .await
                .unwrap();
            let resp = add_partitions_to_txn::decode_response(&mut out.freeze(), version).unwrap();
            let codes: Vec<i16> = resp
                .results
                .iter()
                .flat_map(|t| t.partition_results.iter().map(|p| p.error_code))
                .collect();
            assert_eq!(codes, [want], "v{version}");
        }
    }

    /// gh #314: a partition that doesn't exist is Apache's
    /// UNKNOWN_TOPIC_OR_PARTITION (3), the others in the request are
    /// OPERATION_NOT_ATTEMPTED (55), and nothing is added. EndTxn writes a
    /// marker to each recorded partition, and writing creates it, so this used
    /// to reach outside the data dir with a path-like name.
    #[tokio::test]
    async fn a_partition_that_does_not_exist_is_3_and_nothing_is_added() {
        let (_t, b) = broker_with_txn();
        let store = b.txn_state().unwrap();
        let (pid, epoch) = store.get_or_allocate("tx-1", || 42).unwrap();
        let h = AddPartitionsToTxnHandler::new(b);
        let topic = |name: &str, partitions: Vec<i32>| add_partitions_to_txn::Topic {
            name: name.into(),
            partitions,
        };
        let req = add_partitions_to_txn::Request {
            transactional_id: "tx-1".into(),
            producer_id: pid,
            producer_epoch: epoch,
            topics: vec![
                topic("t", vec![0, 1, 2, -7, 99]),
                topic("../../escaped", vec![0]),
                topic("missing", vec![0]),
            ],
        };
        let resp = call(&h, &req).await;
        let codes: Vec<(&str, i32, i16)> = resp
            .results
            .iter()
            .flat_map(|t| {
                t.partition_results
                    .iter()
                    .map(|p| (t.name.as_str(), p.partition_index, p.error_code))
            })
            .collect();
        assert_eq!(
            codes,
            [
                ("t", 0, 55),
                ("t", 1, 55),
                ("t", 2, 3),
                ("t", -7, 3),
                ("t", 99, 3),
                ("../../escaped", 0, 3),
                ("missing", 0, 3),
            ]
        );
        assert!(
            store.snapshot()["tx-1"].partitions.is_empty(),
            "nothing added"
        );
    }
}
